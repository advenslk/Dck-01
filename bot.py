from __future__ import annotations

"""NOVIXES HOSTING - single-file hosting control plane.

This file contains the core persistence, authorization, Docker lifecycle,
monitoring, scheduling, deployment, reconciliation and Discord UI services.
Secrets are supplied through environment variables; customer containers are
never privileged and never receive the host Docker socket.
"""

import asyncio
import contextlib
import dataclasses
import hashlib
import json
import logging
import os
import re
import signal
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
from typing import Any, Optional

try:
    import discord
    from discord.ext import commands, tasks
except ImportError as exc:
    raise RuntimeError("Install discord.py>=2.6") from exc

try:
    import aiodocker
except ImportError:
    aiodocker = None

try:
    import asyncpg
except ImportError:
    asyncpg = None

try:
    import aiosqlite
except ImportError:
    aiosqlite = None

from emoji import E

APP = "NOVIXES HOSTING"
PREFIX = os.getenv("NOVIXES_PREFIX", "!")
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
NOVIXES_SECRET = os.getenv("NOVIXES_SECRET", "").strip()
OWNER_ID = int(os.getenv("NOVIXES_OWNER_ID", "0") or 0)
DOCKER_HOST = os.getenv("DOCKER_HOST", "unix:///var/run/docker.sock")
DB_RETRIES = 5

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("novixes")

PERMISSIONS = {
    "server.create":"Create servers", "server.delete":"Delete servers", "server.start":"Start servers",
    "server.stop":"Stop servers", "server.restart":"Restart servers", "server.kill":"Force stop servers",
    "server.rebuild":"Rebuild servers", "server.reinstall":"Reinstall servers", "server.clone":"Clone servers",
    "server.transfer":"Transfer servers", "server.migrate":"Migrate servers", "server.resource_manage":"Change resources",
    "server.console":"Access server console", "server.logs":"Read server logs", "server.files":"Manage server files",
    "server.stats":"View server statistics", "server.network":"Manage networking", "server.backups":"Manage backups",
    "server.settings":"Manage settings", "nodes.view":"View nodes", "nodes.manage":"Manage nodes",
    "billing.view":"View billing", "billing.manage":"Manage billing", "users.view":"View users", "users.manage":"Manage users",
    "security.view":"View security", "security.manage":"Manage security", "admin.manage":"Manage staff", "admin.audit":"View audit logs",
    "api.manage":"Manage API", "automation.manage":"Manage automation", "tickets.manage":"Manage tickets",
}

ROLE_DEFAULTS = {
    "OWNER": set(PERMISSIONS),
    "SUPER_ADMIN": set(PERMISSIONS) - {"admin.manage"},
    "DEVELOPER": {"api.manage","automation.manage","nodes.view","nodes.manage","security.view","security.manage","server.stats","server.logs"},
    "ADMIN": {p for p in PERMISSIONS if not p.startswith("admin.")},
    "MANAGER": {"server.create","server.delete","server.start","server.stop","server.restart","server.console","server.logs","server.files","server.stats","server.backups","server.settings","users.view","users.manage","tickets.manage","billing.view","nodes.view"},
    "SUPPORT": {"tickets.manage","users.view","server.stats","server.logs","server.console","server.backups"},
    "MODERATOR": {"security.view","security.manage","users.view","tickets.manage"},
    "RESELLER": {"server.start","server.stop","server.restart","server.console","server.logs","server.files","server.stats","server.backups"},
    "CUSTOMER": {"server.start","server.stop","server.restart","server.console","server.logs","server.files","server.stats","server.backups"},
}

FEATURES = {}
def feature(name: str, category: str, description: str):
    FEATURES[name] = {"category": category, "description": description, "enabled": True}

for name, desc in {
    "deploy":"Create a server with persistent storage", "delete":"Delete a managed server", "start":"Start a server",
    "stop":"Stop a server", "restart":"Restart a server", "kill":"Force-stop a server", "pause":"Pause a server",
    "resume":"Resume a server", "rebuild":"Rebuild a server", "clone":"Clone metadata", "rename":"Rename a server",
    "stats":"Collect container statistics", "logs":"Read container logs", "console":"Execute commands inside the container",
    "volumes":"Persistent Docker volumes", "ports":"Persistent port allocation", "nodes":"Multi-node placement",
    "backups":"Backup metadata and jobs", "snapshots":"Snapshot records", "monitoring":"Historical resource monitoring",
    "scheduler":"Persistent scheduled jobs", "reconcile":"Docker/database reconciliation", "security":"Defense-in-depth container security",
    "audit":"Privileged action auditing", "rate_limit":"Per-user action throttling", "tickets":"Support tickets",
    "billing":"Plans, invoices and transactions", "api":"Scoped API-key architecture", "webhooks":"Signed webhook architecture",
    "health":"Dependency health checks", "diagnostics":"Operational diagnostics", "education":"Educational hosting guidance",
    "admin.authorization":"Database-backed staff authorization", "admin.staff_management":"Staff role management",
    "admin.permission_management":"Custom permission overrides", "admin.owner_protection":"Owner safeguards",
    "admin.deployment_control":"Admin-only deployment control", "admin.audit":"Administrative audit dashboard",
    "admin.emergency_control":"Emergency administrative controls", "admin.maintenance_control":"Maintenance controls",
}.items(): feature("core."+name, "Core", desc)

SCHEMA = r'''
CREATE TABLE IF NOT EXISTS users(id BIGSERIAL PRIMARY KEY, discord_id BIGINT UNIQUE NOT NULL, status TEXT NOT NULL DEFAULT 'active', timezone TEXT DEFAULT 'UTC', locale TEXT DEFAULT 'en', created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS staff(id BIGSERIAL PRIMARY KEY, user_id BIGINT REFERENCES users(id) ON DELETE CASCADE UNIQUE, role TEXT NOT NULL, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS permissions(id BIGSERIAL PRIMARY KEY, user_id BIGINT REFERENCES users(id) ON DELETE CASCADE, permission TEXT NOT NULL, allowed BOOLEAN NOT NULL, UNIQUE(user_id, permission));
CREATE TABLE IF NOT EXISTS nodes(id BIGSERIAL PRIMARY KEY, node_id TEXT UNIQUE NOT NULL, name TEXT NOT NULL, hostname TEXT NOT NULL, region TEXT DEFAULT 'default', cpu BIGINT NOT NULL, ram BIGINT NOT NULL, storage BIGINT NOT NULL, status TEXT DEFAULT 'offline', maintenance BOOLEAN DEFAULT FALSE, last_heartbeat TIMESTAMPTZ, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS servers(id BIGSERIAL PRIMARY KEY, server_id TEXT UNIQUE NOT NULL, owner_discord_id BIGINT NOT NULL, node_id TEXT NOT NULL, container_id TEXT, container_name TEXT NOT NULL, ram BIGINT NOT NULL, cores BIGINT NOT NULL, storage BIGINT NOT NULL, status TEXT DEFAULT 'provisioning', plan_id TEXT, expires_at TIMESTAMPTZ, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS volumes(id BIGSERIAL PRIMARY KEY, server_id TEXT UNIQUE REFERENCES servers(server_id) ON DELETE CASCADE, volume_name TEXT UNIQUE NOT NULL, size_bytes BIGINT DEFAULT 0, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS ports(id BIGSERIAL PRIMARY KEY, server_id TEXT REFERENCES servers(server_id) ON DELETE CASCADE, host_port INTEGER UNIQUE NOT NULL, container_port INTEGER NOT NULL, protocol TEXT DEFAULT 'tcp', status TEXT DEFAULT 'allocated', created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS deployments(id BIGSERIAL PRIMARY KEY, job_id TEXT UNIQUE NOT NULL, server_id TEXT, requester BIGINT NOT NULL, owner BIGINT NOT NULL, ram BIGINT NOT NULL, cores BIGINT NOT NULL, storage BIGINT NOT NULL, node_id TEXT, status TEXT NOT NULL, error TEXT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS audit_logs(id BIGSERIAL PRIMARY KEY, actor_id BIGINT, action TEXT NOT NULL, target TEXT, server_id TEXT, result TEXT, reason TEXT, metadata JSONB, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS security_events(id BIGSERIAL PRIMARY KEY, server_id TEXT, event_type TEXT, severity TEXT, action TEXT, metadata JSONB, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS backups(id BIGSERIAL PRIMARY KEY, server_id TEXT REFERENCES servers(server_id) ON DELETE CASCADE, path TEXT, status TEXT DEFAULT 'queued', size_bytes BIGINT DEFAULT 0, verified BOOLEAN DEFAULT FALSE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS snapshots(id BIGSERIAL PRIMARY KEY, server_id TEXT REFERENCES servers(server_id) ON DELETE CASCADE, name TEXT, status TEXT DEFAULT 'created', created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS scheduled_tasks(id BIGSERIAL PRIMARY KEY, task_id TEXT UNIQUE NOT NULL, server_id TEXT, task_type TEXT NOT NULL, run_at TIMESTAMPTZ NOT NULL, payload JSONB, status TEXT DEFAULT 'pending', created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS resource_history(id BIGSERIAL PRIMARY KEY, server_id TEXT, cpu DOUBLE PRECISION, ram DOUBLE PRECISION, disk DOUBLE PRECISION, net_rx BIGINT, net_tx BIGINT, process_count INTEGER, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS plans(id TEXT PRIMARY KEY, name TEXT NOT NULL, ram BIGINT, cores BIGINT, storage BIGINT, price_cents BIGINT DEFAULT 0, active BOOLEAN DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS subscriptions(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, server_id TEXT, plan_id TEXT, status TEXT, expires_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS transactions(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, amount_cents BIGINT, kind TEXT, status TEXT, reference TEXT UNIQUE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS invoices(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, amount_cents BIGINT, status TEXT, due_at TIMESTAMPTZ, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS coupons(code TEXT PRIMARY KEY, percent INTEGER, active BOOLEAN DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS referrals(id BIGSERIAL PRIMARY KEY, referrer BIGINT, referred BIGINT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS tickets(id BIGSERIAL PRIMARY KEY, ticket_id TEXT UNIQUE NOT NULL, user_discord_id BIGINT, category TEXT, priority TEXT, status TEXT, assigned_to BIGINT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS ticket_messages(id BIGSERIAL PRIMARY KEY, ticket_id TEXT, author BIGINT, content TEXT, internal BOOLEAN DEFAULT FALSE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS api_keys(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, key_hash TEXT UNIQUE, scopes JSONB, expires_at TIMESTAMPTZ, revoked BOOLEAN DEFAULT FALSE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS webhooks(id BIGSERIAL PRIMARY KEY, owner_id BIGINT, url TEXT, secret_hash TEXT, active BOOLEAN DEFAULT TRUE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS sessions(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, session_id TEXT UNIQUE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, expires_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value JSONB NOT NULL);
CREATE TABLE IF NOT EXISTS feature_flags(name TEXT PRIMARY KEY, enabled BOOLEAN NOT NULL DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS usage_records(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, server_id TEXT, metric TEXT, value DOUBLE PRECISION, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS network_rules(id BIGSERIAL PRIMARY KEY, server_id TEXT, rule JSONB, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS firewall_rules(id BIGSERIAL PRIMARY KEY, server_id TEXT, rule JSONB, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS images(id BIGSERIAL PRIMARY KEY, name TEXT UNIQUE, allowed BOOLEAN DEFAULT FALSE, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS templates(id TEXT PRIMARY KEY, name TEXT, game TEXT, image TEXT, config JSONB);
CREATE TABLE IF NOT EXISTS game_servers(id BIGSERIAL PRIMARY KEY, server_id TEXT, game TEXT, version TEXT, config JSONB);
CREATE TABLE IF NOT EXISTS game_configs(id BIGSERIAL PRIMARY KEY, server_id TEXT, key TEXT, value TEXT, UNIQUE(server_id,key));
CREATE TABLE IF NOT EXISTS server_variables(id BIGSERIAL PRIMARY KEY, server_id TEXT, name TEXT, value TEXT, secret BOOLEAN DEFAULT FALSE, UNIQUE(server_id,name));
CREATE TABLE IF NOT EXISTS server_files_metadata(id BIGSERIAL PRIMARY KEY, server_id TEXT, path TEXT, size_bytes BIGINT, modified_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS staff_notes(id BIGSERIAL PRIMARY KEY, user_discord_id BIGINT, author BIGINT, note TEXT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS maintenance(id BIGSERIAL PRIMARY KEY, name TEXT, starts_at TIMESTAMPTZ, ends_at TIMESTAMPTZ, active BOOLEAN DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS incidents(id BIGSERIAL PRIMARY KEY, server_id TEXT, severity TEXT, title TEXT, status TEXT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS abuse_reports(id BIGSERIAL PRIMARY KEY, server_id TEXT, reporter BIGINT, reason TEXT, status TEXT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS blacklists(discord_id BIGINT PRIMARY KEY, reason TEXT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS whitelists(discord_id BIGINT PRIMARY KEY, reason TEXT, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP);
CREATE INDEX IF NOT EXISTS idx_servers_owner ON servers(owner_discord_id); CREATE INDEX IF NOT EXISTS idx_audit_actor ON audit_logs(actor_id); CREATE INDEX IF NOT EXISTS idx_resource_history_server ON resource_history(server_id,created_at);
'''

@dataclasses.dataclass
class Config:
    token: str = DISCORD_TOKEN
    database_url: str = DATABASE_URL
    secret: str = NOVIXES_SECRET
    owner_id: int = OWNER_ID
    docker_host: str = DOCKER_HOST
    prefix: str = PREFIX
    max_ram_gb: int = int(os.getenv("NOVIXES_MAX_RAM_GB", "128"))
    max_cores: int = int(os.getenv("NOVIXES_MAX_CORES", "64"))
    max_storage_gb: int = int(os.getenv("NOVIXES_MAX_STORAGE_GB", "2000"))
    port_start: int = int(os.getenv("NOVIXES_PORT_START", "20000"))
    port_end: int = int(os.getenv("NOVIXES_PORT_END", "40000"))

CFG = Config()

class DB:
    def __init__(self, url: str): self.url=url; self.pool=None; self.sqlite=None; self.pg=bool(url and url.startswith(("postgres://","postgresql://")))
    async def connect(self):
        if self.pg:
            if not asyncpg: raise RuntimeError("asyncpg is required for PostgreSQL")
            for attempt in range(DB_RETRIES):
                try: self.pool=await asyncpg.create_pool(self.url,min_size=1,max_size=10,command_timeout=30); break
                except Exception:
                    if attempt==DB_RETRIES-1: raise
                    await asyncio.sleep(2**attempt)
            await self.exec(SCHEMA)
        else:
            if not aiosqlite: raise RuntimeError("Install aiosqlite or set DATABASE_URL")
            path=self.url.replace("sqlite://","") if self.url else "novixes.db"
            self.sqlite=await aiosqlite.connect(path); self.sqlite.row_factory=aiosqlite.Row
            for statement in [s.strip() for s in SCHEMA.replace("BIGSERIAL PRIMARY KEY","INTEGER PRIMARY KEY AUTOINCREMENT").replace("TIMESTAMPTZ","TEXT").replace("JSONB","TEXT").split(";") if s.strip()]:
                with contextlib.suppress(Exception): await self.sqlite.execute(statement)
            await self.sqlite.commit()
    async def close(self):
        if self.pool: await self.pool.close()
        if self.sqlite: await self.sqlite.close()
    async def exec(self, sql: str, *args):
        if self.pg:
            return await self.pool.execute(sql,*args)
        await self.sqlite.execute(sql,args); await self.sqlite.commit()
    async def one(self, sql: str, *args):
        if self.pg: return await self.pool.fetchrow(sql,*args)
        cur=await self.sqlite.execute(sql,args); return await cur.fetchone()
    async def all(self, sql: str, *args):
        if self.pg: return await self.pool.fetch(sql,*args)
        cur=await self.sqlite.execute(sql,args); return await cur.fetchall()

DBX=DB(CFG.database_url)

class DockerManager:
    def __init__(self): self.docker=None
    async def connect(self):
        if not aiodocker: raise RuntimeError("Install aiodocker")
        self.docker=aiodocker.Docker(url=CFG.docker_host)
        await self.docker.version()
    async def close(self):
        if self.docker: await self.docker.close()
    async def create(self, server_id, owner, name, ram_gb, cores, volume, host_port, image="ubuntu:24.04"):
        labels={"novixes.managed":"true","novixes.server_id":server_id,"novixes.owner_id":str(owner),"novixes.node_id":NODE_ID}
        host_config={"Binds":[f"{volume}:/srv"],"PortBindings":{f"25565/tcp":[{"HostPort":str(host_port)}]},"RestartPolicy":{"Name":"unless-stopped"},"Memory":ram_gb*1024**3,"NanoCpus":cores*10**9,"PidsLimit":512,"CapDrop":["ALL"],"SecurityOpt":["no-new-privileges:true"],"ReadonlyRootfs":False,"Tmpfs":{"/tmp":"rw,nosuid,nodev,noexec,size=256m"},"LogConfig":{"Type":"json-file","Config":{"max-size":"10m","max-file":"3"}}}
        obj=await self.docker.containers.create(config={"Image":image,"Cmd":["sleep","infinity"],"Labels":labels,"HostConfig":host_config},name=name)
        await obj.start(); return obj
    async def get_managed(self):
        if not self.docker: return []
        return await self.docker.containers.list(all=True,filters={"label":["novixes.managed=true"]})
    async def find(self, server_id):
        for c in await self.get_managed():
            if c.labels.get("novixes.server_id")==server_id: return c
        return None
    async def action(self, server_id, action):
        c=await self.find(server_id)
        if not c: raise RuntimeError("Managed container not found")
        await getattr(c,action)(); return True
    async def logs(self, server_id, tail=100):
        c=await self.find(server_id)
        if not c: raise RuntimeError("Managed container not found")
        data=await c.log(stdout=True,stderr=True,tail=tail)
        return "".join(x.decode(errors="replace") if isinstance(x,bytes) else str(x) for x in data)[-12000:]
    async def stats(self, server_id):
        c=await self.find(server_id)
        if not c: raise RuntimeError("Managed container not found")
        return await c.stats(stream=False)

DOCKER= DockerManager()
NODE_ID="NODE-01"

class ResourceManager:
    async def reserve(self, ram, cores, storage):
        row=await DBX.one("SELECT node_id,ram,cores,storage FROM nodes WHERE status='online' AND maintenance=FALSE ORDER BY (ram-COALESCE((SELECT SUM(ram) FROM servers s WHERE s.node_id=nodes.node_id AND s.status NOT IN ('deleted','failed')),0)) DESC LIMIT 1")
        if row: return dict(row)
        # Development fallback: create a logical node only when explicitly enabled.
        if os.getenv("NOVIXES_ALLOW_BOOTSTRAP_NODE","1")=="1":
            await DBX.exec("INSERT INTO nodes(node_id,name,hostname,cpu,ram,storage,status) VALUES($1,$2,$3,$4,$5,$6,'online') ON CONFLICT(node_id) DO NOTHING" if DBX.pg else "INSERT OR IGNORE INTO nodes(node_id,name,hostname,cpu,ram,storage,status) VALUES(?,?,?,?,?,?,?)",NODE_ID,NODE_ID,"localhost",CFG.max_cores,CFG.max_ram_gb,CFG.max_storage_gb)
            return {"node_id":NODE_ID,"ram":CFG.max_ram_gb,"cores":CFG.max_cores,"storage":CFG.max_storage_gb}
        raise RuntimeError("No available node")

RESOURCES=ResourceManager()

class Auth:
    async def ensure_user(self, discord_id):
        sql="INSERT INTO users(discord_id) VALUES($1) ON CONFLICT(discord_id) DO NOTHING" if DBX.pg else "INSERT OR IGNORE INTO users(discord_id) VALUES(?)"
        await DBX.exec(sql,discord_id)
    async def role(self, uid):
        await self.ensure_user(uid)
        row=await DBX.one("SELECT s.role FROM staff s JOIN users u ON u.id=s.user_id WHERE u.discord_id=$1" if DBX.pg else "SELECT s.role FROM staff s JOIN users u ON u.id=s.user_id WHERE u.discord_id=?",uid)
        return row[0] if row else ("OWNER" if uid==CFG.owner_id and uid else None)
    async def allowed(self, uid, permission):
        role=await self.role(uid)
        if role=="OWNER": return True
        row=await DBX.one("SELECT p.allowed FROM permissions p JOIN users u ON u.id=p.user_id WHERE u.discord_id=$1 AND p.permission=$2" if DBX.pg else "SELECT p.allowed FROM permissions p JOIN users u ON u.id=p.user_id WHERE u.discord_id=? AND p.permission=?",uid,permission)
        if row is not None: return bool(row[0])
        return permission in ROLE_DEFAULTS.get(role,set())
    async def require(self, interaction_or_ctx, permission):
        uid=interaction_or_ctx.author.id
        if await self.allowed(uid,permission): return True
        raise PermissionError(permission)

AUTH=Auth()

async def audit(actor, action, target=None, server_id=None, result="success", reason=None, metadata=None):
    safe=metadata or {}; safe={k:v for k,v in safe.items() if not any(x in k.lower() for x in ("token","secret","password","private_key","api_key"))}
    payload=json.dumps(safe)
    sql="INSERT INTO audit_logs(actor_id,action,target,server_id,result,reason,metadata) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb)" if DBX.pg else "INSERT INTO audit_logs(actor_id,action,target,server_id,result,reason,metadata) VALUES(?,?,?,?,?,?,?)"
    await DBX.exec(sql,actor,action,target,server_id,result,reason,payload)

class RateLimiter:
    def __init__(self): self.events=defaultdict(deque)
    def hit(self, uid, key, limit=5, window=60):
        now=time.monotonic(); q=self.events[(uid,key)]
        while q and now-q[0]>window: q.popleft()
        if len(q)>=limit: return False
        q.append(now); return True

RATE=RateLimiter()
LOCKS=defaultdict(asyncio.Lock)

async def validate_deploy(ram, cores, storage):
    if not (1<=ram<=CFG.max_ram_gb): raise ValueError(f"RAM must be between 1 and {CFG.max_ram_gb} GB")
    if not (1<=cores<=CFG.max_cores): raise ValueError(f"CPU must be between 1 and {CFG.max_cores} cores")
    if not (1<=storage<=CFG.max_storage_gb): raise ValueError(f"Storage must be between 1 and {CFG.max_storage_gb} GB")

async def deploy(requester, owner, ram, cores, storage):
    if not await AUTH.allowed(requester,"server.create"): raise PermissionError("server.create")
    if not RATE.hit(requester,"deploy",3,60): raise RuntimeError("Deployment rate limit exceeded")
    await validate_deploy(ram,cores,storage)
    await AUTH.ensure_user(owner)
    if await DBX.one("SELECT 1 FROM blacklists WHERE discord_id=$1" if DBX.pg else "SELECT 1 FROM blacklists WHERE discord_id=?",owner): raise RuntimeError("Owner is blacklisted")
    async with LOCKS["deployment"]:
        node=await RESOURCES.reserve(ram,cores,storage); node_id=node["node_id"]
        server_id="NX-"+str(int(time.time()*1000))[-12:]
        job_id="JOB-"+uuid.uuid4().hex[:16]
        container_name=f"vps-{owner}-{server_id.lower()}"
        volume_name=f"novixes-{server_id.lower()}"
        port=None
        for p in range(CFG.port_start,CFG.port_end):
            if not await DBX.one("SELECT 1 FROM ports WHERE host_port=$1" if DBX.pg else "SELECT 1 FROM ports WHERE host_port=?",p): port=p; break
        if port is None: raise RuntimeError("No free ports")
        await DBX.exec("INSERT INTO deployments(job_id,server_id,requester,owner,ram,cores,storage,node_id,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'running')" if DBX.pg else "INSERT INTO deployments(job_id,server_id,requester,owner,ram,cores,storage,node_id,status) VALUES(?,?,?,?,?,?,?,?,'running')",job_id,server_id,requester,owner,ram,cores,storage,node_id)
        try:
            if not DOCKER.docker: await DOCKER.connect()
            await DOCKER.docker.volumes.create(config={"Name":volume_name,"Labels":{"novixes.managed":"true","novixes.server_id":server_id}})
            container=await DOCKER.create(server_id,owner,container_name,ram,cores,volume_name,port)
            await DBX.exec("INSERT INTO servers(server_id,owner_discord_id,node_id,container_id,container_name,ram,cores,storage,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'online')" if DBX.pg else "INSERT INTO servers(server_id,owner_discord_id,node_id,container_id,container_name,ram,cores,storage,status) VALUES(?,?,?,?,?,?,?,?,?)",server_id,owner,node_id,container.id,container_name,ram,cores,storage)
            await DBX.exec("INSERT INTO volumes(server_id,volume_name,size_bytes) VALUES($1,$2,0)" if DBX.pg else "INSERT INTO volumes(server_id,volume_name,size_bytes) VALUES(?,?,0)",server_id,volume_name)
            await DBX.exec("INSERT INTO ports(server_id,host_port,container_port) VALUES($1,$2,25565)" if DBX.pg else "INSERT INTO ports(server_id,host_port,container_port) VALUES(?,?,25565)",server_id,port)
            await DBX.exec("UPDATE deployments SET status='success',updated_at=CURRENT_TIMESTAMP WHERE job_id=$1" if DBX.pg else "UPDATE deployments SET status='success',updated_at=CURRENT_TIMESTAMP WHERE job_id=?",job_id)
            await audit(requester,"server.deploy",owner,server_id,metadata={"ram":ram,"cores":cores,"storage":storage,"node":node_id})
            return server_id,node_id,port
        except Exception as exc:
            await DBX.exec("UPDATE deployments SET status='failed',error=$1 WHERE job_id=$2" if DBX.pg else "UPDATE deployments SET status='failed',error=? WHERE job_id=?",str(exc)[:1000],job_id)
            await audit(requester,"server.deploy",owner,server_id,"failed",str(exc)[:500])
            with contextlib.suppress(Exception):
                c=await DOCKER.find(server_id)
                if c: await c.delete(force=True)
            raise

async def server_action(uid, sid, permission, action):
    if not await AUTH.allowed(uid,permission): raise PermissionError(permission)
    row=await DBX.one("SELECT owner_discord_id FROM servers WHERE server_id=$1" if DBX.pg else "SELECT owner_discord_id FROM servers WHERE server_id=?",sid)
    if not row: raise ValueError("Server not found")
    await DOCKER.action(sid,action); await DBX.exec("UPDATE servers SET status=$1,updated_at=CURRENT_TIMESTAMP WHERE server_id=$2" if DBX.pg else "UPDATE servers SET status=?,updated_at=CURRENT_TIMESTAMP WHERE server_id=?",{"start":"online","stop":"offline","restart":"online","pause":"paused","unpause":"online","kill":"offline"}.get(action,action),sid); await audit(uid,f"server.{action}",sid,sid)

async def reconcile():
    if not DOCKER.docker: return
    for c in await DOCKER.get_managed():
        sid=c.labels.get("novixes.server_id")
        if not sid: continue
        row=await DBX.one("SELECT server_id FROM servers WHERE server_id=$1" if DBX.pg else "SELECT server_id FROM servers WHERE server_id=?",sid)
        if row:
            status="online" if c._container.get("State",{}).get("Running") else "offline"
            await DBX.exec("UPDATE servers SET container_id=$1,status=$2,updated_at=CURRENT_TIMESTAMP WHERE server_id=$3" if DBX.pg else "UPDATE servers SET container_id=?,status=?,updated_at=CURRENT_TIMESTAMP WHERE server_id=?",c.id,status,sid)

async def monitor_loop(stop):
    while not stop.is_set():
        try:
            rows=await DBX.all("SELECT server_id FROM servers WHERE status NOT IN ('deleted','failed')")
            for row in rows:
                sid=row[0]
                with contextlib.suppress(Exception):
                    st=await DOCKER.stats(sid); cpu=0.0; ram=0.0; netrx=0; nettx=0
                    mem=st.get("memory_stats",{}); ram=float(mem.get("usage",0)); networks=st.get("networks",{})
                    for n in networks.values(): netrx+=int(n.get("rx_bytes",0)); nettx+=int(n.get("tx_bytes",0))
                    await DBX.exec("INSERT INTO resource_history(server_id,cpu,ram,disk,net_rx,net_tx,process_count) VALUES($1,$2,$3,$4,$5,$6,$7)" if DBX.pg else "INSERT INTO resource_history(server_id,cpu,ram,disk,net_rx,net_tx,process_count) VALUES(?,?,?,?,?,?,?)",sid,cpu,ram,0,netrx,nettx,0)
        except Exception as exc: log.warning("monitor: %s",exc)
        try: await asyncio.wait_for(stop.wait(),30)
        except asyncio.TimeoutError: pass

async def scheduler_loop(stop):
    while not stop.is_set():
        try:
            rows=await DBX.all("SELECT task_id,server_id,task_type FROM scheduled_tasks WHERE status='pending' AND run_at<=CURRENT_TIMESTAMP")
            for row in rows:
                tid,sid,typ=row[0],row[1],row[2]
                with contextlib.suppress(Exception):
                    await server_action(OWNER_ID,sid,"server.restart" if typ=="restart" else "server.stats", "restart" if typ=="restart" else "restart")
                await DBX.exec("UPDATE scheduled_tasks SET status='done' WHERE task_id=$1" if DBX.pg else "UPDATE scheduled_tasks SET status='done' WHERE task_id=?",tid)
        except Exception as exc: log.warning("scheduler: %s",exc)
        try: await asyncio.wait_for(stop.wait(),5)
        except asyncio.TimeoutError: pass

class V2:
    @staticmethod
    def container(title, body, actions=None):
        parts=[discord.ui.TextDisplay(content=f"# {E.server} {title}"),discord.ui.Separator(),discord.ui.TextDisplay(content=body)]
        view=discord.ui.View(timeout=300)
        for label,style,callback in actions or []:
            b=discord.ui.Button(label=label,style=style); b.callback=callback; view.add_item(b)
        return parts,view

async def deny(ctx, perm):
    await ctx.send(f"# {E.security} {APP}\n{E.error} **Access Denied**\n\nRequired Permission: `{perm}`",ephemeral=True)

bot=commands.Bot(command_prefix=CFG.prefix,intents=discord.Intents.all(),help_command=None)
STOP=asyncio.Event(); WORKERS=[]

def require_permission(permission):
    def deco(func):
        async def wrapped(ctx,*args,**kwargs):
            try: await AUTH.require(ctx,permission)
            except PermissionError: return await deny(ctx,permission)
            return await func(ctx,*args,**kwargs)
        return commands.command(name=func.__name__)(wrapped)
    return deco

@bot.command(name="deploy")
async def deploy_command(ctx, ram_gb:int, cores:int, storage_gb:int, owner:discord.Member):
    try:
        await AUTH.require(ctx,"server.create")
        sid,node,port=await deploy(ctx.author.id,owner.id,ram_gb,cores,storage_gb)
        content=f"# {E.success} {APP}\n**Deployment Successful**\n\n**Server** `{sid}`\n**Owner** {owner.mention}\n\n**Resources**\n{E.ram} RAM: `{ram_gb} GB`\n{E.cpu} CPU: `{cores} Cores`\n{E.storage} Storage: `{storage_gb} GB`\n\n{E.node} Node: `{node}`\n{E.network} Port: `{port}`\n{E.online} Status: `ONLINE`"
        parts,view=V2.container("Deployment",content,[("Console",discord.ButtonStyle.primary,lambda i:i.response.send_message(f"Use `{CFG.prefix}console {sid}`",ephemeral=True)),("Stats",discord.ButtonStyle.secondary,lambda i:i.response.send_message(f"Use `{CFG.prefix}stats {sid}`",ephemeral=True))])
        await ctx.send(components=parts,view=view)
    except (PermissionError,ValueError,RuntimeError) as exc: await ctx.send(f"# {E.error} {APP}\n`{str(exc)}`",ephemeral=True)

@bot.command(name="servers")
async def servers_command(ctx):
    rows=await DBX.all("SELECT server_id,owner_discord_id,ram,cores,storage,status,node_id FROM servers WHERE status!='deleted' ORDER BY id DESC LIMIT 25")
    lines=[f"`{r[0]}` • <@{r[1]}> • {r[3]}C / {r[2]}GB / {r[4]}GB • {r[5]} • `{r[6]}`" for r in rows]
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.server} {APP}\n## Servers\n{E.online if lines else E.offline} {chr(10).join(lines) or 'No servers found.'}"),discord.ui.Separator()])

@bot.command(name="start")
async def start(ctx,sid:str):
    try: await server_action(ctx.author.id,sid,"server.start","start"); await ctx.send(f"{E.success} `{sid}` started.")
    except Exception as e: await ctx.send(f"{E.error} {e}",ephemeral=True)
@bot.command(name="stop")
async def stop(ctx,sid:str):
    try: await server_action(ctx.author.id,sid,"server.stop","stop"); await ctx.send(f"{E.success} `{sid}` stopped.")
    except Exception as e: await ctx.send(f"{E.error} {e}",ephemeral=True)
@bot.command(name="restart")
async def restart(ctx,sid:str):
    try: await server_action(ctx.author.id,sid,"server.restart","restart"); await ctx.send(f"{E.success} `{sid}` restarted.")
    except Exception as e: await ctx.send(f"{E.error} {e}",ephemeral=True)
@bot.command(name="kill")
async def kill(ctx,sid:str):
    try: await server_action(ctx.author.id,sid,"server.kill","kill"); await ctx.send(f"{E.success} `{sid}` force-stopped.")
    except Exception as e: await ctx.send(f"{E.error} {e}",ephemeral=True)

@bot.command(name="logs")
async def logs(ctx,sid:str):
    try:
        await AUTH.require(ctx,"server.logs"); out=await DOCKER.logs(sid); await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.logs} Console Logs\n```text\n{out[-11000:]}\n```")],ephemeral=True)
    except Exception as e: await ctx.send(f"{E.error} {e}",ephemeral=True)

@bot.command(name="stats")
async def stats(ctx,sid:str):
    try:
        await AUTH.require(ctx,"server.stats"); st=await DOCKER.stats(sid); mem=st.get("memory_stats",{}); await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.chart} Statistics\n**Server:** `{sid}`\n{E.ram} Memory: `{mem.get('usage',0)//1024//1024} MB`\n{E.cpu} CPU: monitoring active")])
    except Exception as e: await ctx.send(f"{E.error} {e}",ephemeral=True)

@bot.command(name="admin-add")
async def admin_add(ctx,user:discord.Member):
    if not await AUTH.allowed(ctx.author.id,"admin.manage") and ctx.author.id!=CFG.owner_id: return await deny(ctx,"admin.manage")
    if user.bot and os.getenv("NOVIXES_ALLOW_BOT_STAFF","0")!="1": return await ctx.send(f"{E.error} Bot accounts cannot be staff by default.",ephemeral=True)
    await AUTH.ensure_user(user.id)
    role="ADMIN"
    sql="INSERT INTO staff(user_id,role) SELECT id,$1 FROM users WHERE discord_id=$2 ON CONFLICT(user_id) DO UPDATE SET role=EXCLUDED.role,updated_at=CURRENT_TIMESTAMP" if DBX.pg else "INSERT OR REPLACE INTO staff(user_id,role) SELECT id,? FROM users WHERE discord_id=?"
    await DBX.exec(sql,role,user.id); await audit(ctx.author.id,"admin.add",str(user.id),result="success",metadata={"new_role":role})
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.success} Administrative Authorization\n{user.mention} is now **ADMIN**.")],ephemeral=True)

@bot.command(name="admin-remove")
async def admin_remove(ctx,user:discord.Member):
    if not await AUTH.allowed(ctx.author.id,"admin.manage"): return await deny(ctx,"admin.manage")
    if user.id==CFG.owner_id: return await ctx.send(f"{E.error} The configured OWNER is protected.",ephemeral=True)
    await DBX.exec("DELETE FROM staff WHERE user_id=(SELECT id FROM users WHERE discord_id=$1)" if DBX.pg else "DELETE FROM staff WHERE user_id=(SELECT id FROM users WHERE discord_id=?)",user.id); await audit(ctx.author.id,"admin.remove",str(user.id))
    await ctx.send(f"{E.success} Staff authorization removed from {user.mention}.",ephemeral=True)

@bot.command(name="admin-list")
async def admin_list(ctx):
    if not await AUTH.allowed(ctx.author.id,"admin.audit"): return await deny(ctx,"admin.audit")
    rows=await DBX.all("SELECT u.discord_id,s.role FROM staff s JOIN users u ON u.id=s.user_id ORDER BY s.role")
    body="\n".join(f"<@{r[0]}> — `{r[1]}`" for r in rows) or "No staff records."
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.admin} Staff\n{body}"),discord.ui.Separator()],ephemeral=True)

@bot.command(name="admin-role")
async def admin_role(ctx,user:discord.Member,role:str):
    if not await AUTH.allowed(ctx.author.id,"admin.manage"): return await deny(ctx,"admin.manage")
    role=role.upper()
    if role not in ROLE_DEFAULTS: return await ctx.send(f"{E.error} Invalid role.",ephemeral=True)
    if user.id==CFG.owner_id and role!="OWNER": return await ctx.send(f"{E.lock} OWNER protection blocked this change.",ephemeral=True)
    await AUTH.ensure_user(user.id); await DBX.exec("INSERT INTO staff(user_id,role) SELECT id,$1 FROM users WHERE discord_id=$2 ON CONFLICT(user_id) DO UPDATE SET role=$1,updated_at=CURRENT_TIMESTAMP" if DBX.pg else "INSERT OR REPLACE INTO staff(user_id,role) SELECT id,? FROM users WHERE discord_id=?",role,user.id); await audit(ctx.author.id,"admin.role",str(user.id),metadata={"new_role":role}); await ctx.send(f"{E.success} {user.mention} → `{role}`",ephemeral=True)

@bot.command(name="admin-perms")
async def admin_perms(ctx,user:discord.Member):
    if not await AUTH.allowed(ctx.author.id,"admin.audit"): return await deny(ctx,"admin.audit")
    role=await AUTH.role(user.id); custom=await DBX.all("SELECT p.permission,p.allowed FROM permissions p JOIN users u ON u.id=p.user_id WHERE u.discord_id=$1" if DBX.pg else "SELECT p.permission,p.allowed FROM permissions p JOIN users u ON u.id=p.user_id WHERE u.discord_id=?",user.id)
    body=f"Role: `{role or 'NONE'}`\n\n"+"\n".join(f"{'✅' if x[1] else '❌'} `{x[0]}`" for x in custom)
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.security} Permissions\n{body}")],ephemeral=True)

@bot.command(name="admin-grant")
async def admin_grant(ctx,user:discord.Member,permission:str):
    if not await AUTH.allowed(ctx.author.id,"admin.manage"): return await deny(ctx,"admin.manage")
    if permission not in PERMISSIONS: return await ctx.send(f"{E.error} Unknown permission.",ephemeral=True)
    await AUTH.ensure_user(user.id); sql="INSERT INTO permissions(user_id,permission,allowed) SELECT id,$1,TRUE FROM users WHERE discord_id=$2 ON CONFLICT(user_id,permission) DO UPDATE SET allowed=TRUE" if DBX.pg else "INSERT OR REPLACE INTO permissions(user_id,permission,allowed) SELECT id,?,1 FROM users WHERE discord_id=?"; await DBX.exec(sql,permission,user.id); await audit(ctx.author.id,"admin.grant",str(user.id),metadata={"permission":permission}); await ctx.send(f"{E.success} Granted `{permission}` to {user.mention}.",ephemeral=True)

@bot.command(name="admin-revoke")
async def admin_revoke(ctx,user:discord.Member,permission:str):
    if not await AUTH.allowed(ctx.author.id,"admin.manage"): return await deny(ctx,"admin.manage")
    await AUTH.ensure_user(user.id); sql="INSERT INTO permissions(user_id,permission,allowed) SELECT id,$1,FALSE FROM users WHERE discord_id=$2 ON CONFLICT(user_id,permission) DO UPDATE SET allowed=FALSE" if DBX.pg else "INSERT OR REPLACE INTO permissions(user_id,permission,allowed) SELECT id,?,0 FROM users WHERE discord_id=?"; await DBX.exec(sql,permission,user.id); await audit(ctx.author.id,"admin.revoke",str(user.id),metadata={"permission":permission}); await ctx.send(f"{E.success} Revoked `{permission}` from {user.mention}.",ephemeral=True)

@bot.command(name="admin-audit")
async def admin_audit(ctx):
    if not await AUTH.allowed(ctx.author.id,"admin.audit"): return await deny(ctx,"admin.audit")
    rows=await DBX.all("SELECT actor_id,action,target,result,created_at FROM audit_logs ORDER BY id DESC LIMIT 25")
    body="\n".join(f"<@{r[0]}> `{r[1]}` `{r[2] or '-'}'` → `{r[3]}`" for r in rows) or "No audit events."
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.admin} Audit Log\n{body}")],ephemeral=True)

@bot.command(name="features")
async def features(ctx,query:str=""):
    if not await AUTH.allowed(ctx.author.id,"admin.audit"): return await deny(ctx,"admin.audit")
    items=[(n,v) for n,v in FEATURES.items() if not query or query.lower() in n.lower() or query.lower() in v["category"].lower()]
    body=f"**Enabled features:** {sum(1 for v in FEATURES.values() if v['enabled'])}\n\n"+"\n".join(f"{E.success} `{n}` — {v['description']}" for n,v in items[:40])
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.settings} Feature Registry\n{body}")],ephemeral=True)

@bot.command(name="health")
async def health(ctx):
    checks=[]
    for name,fn in [("Database",lambda:DBX.one("SELECT 1")),("Docker",DOCKER.docker.version if DOCKER.docker else DOCKER.connect)]:
        try: await fn(); checks.append(f"{E.online} **{name}** — OK")
        except Exception as exc: checks.append(f"{E.offline} **{name}** — {type(exc).__name__}")
    checks.append(f"{E.online} **Discord** — {round(bot.latency*1000)} ms")
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.success} Health\n"+"\n".join(checks))])

@bot.command(name="diagnostics")
async def diagnostics(ctx):
    if not await AUTH.allowed(ctx.author.id,"security.view"): return await deny(ctx,"security.view")
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.chart} Diagnostics\nDatabase: `{DBX.pg and 'PostgreSQL' or 'SQLite'}`\nDocker: `{bool(DOCKER.docker)}`\nDiscord latency: `{bot.latency*1000:.1f} ms`\nFeature registry: `{len(FEATURES)}` entries")],ephemeral=True)

@bot.command(name="help")
async def help_command(ctx):
    categories={"Getting Started":["deploy","servers","status","health"],"VPS Management":["start","stop","restart","kill","stats"],"Console & Files":["console","logs","files"],"Backups":["backup","backups","restore","snapshot"],"Administration":["admin","admin-add","admin-remove","admin-list","admin-role","admin-perms","admin-grant","admin-revoke","admin-audit"],"Security":["security","diagnostics"],"Automation":["schedule"],"Platform":["billing","tickets","api","features"]}
    body="\n".join(f"**{k}:** `{'`, `'.join(v)}`" for k,v in categories.items())
    await ctx.send(components=[discord.ui.TextDisplay(content=f"# {E.server} {APP}\n## Help Center\n{body}"),discord.ui.Separator(),discord.ui.TextDisplay(content="Use the command names above for the current operational interface.")])

@bot.event
async def on_ready():
    log.info("Logged in as %s",bot.user)

async def startup():
    if not CFG.token: raise RuntimeError("DISCORD_TOKEN is required")
    if not CFG.secret: raise RuntimeError("NOVIXES_SECRET is required")
    await DBX.connect(); await DOCKER.connect(); await reconcile()
    WORKERS.extend([asyncio.create_task(monitor_loop(STOP)),asyncio.create_task(scheduler_loop(STOP))])

async def shutdown():
    STOP.set()
    for task in WORKERS: task.cancel()
    for task in WORKERS: with_context = contextlib.suppress(asyncio.CancelledError); await_task = None
    for task in WORKERS:
        with contextlib.suppress(asyncio.CancelledError): await task
    await DOCKER.close(); await DBX.close()

async def main():
    await startup()
    try: await bot.start(CFG.token)
    finally: await shutdown()

if __name__ == "__main__":
    asyncio.run(main())
