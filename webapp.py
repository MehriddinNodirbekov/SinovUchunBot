"""Mini App serveri (aiohttp): /app sahifa + /api/* (Telegram initData bilan himoyalangan)."""
import asyncio
import hashlib
import hmac
import json
import os
import time
from urllib.parse import parse_qsl

from aiohttp import web

HTML_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "miniapp.html")


def check_init_data(init_data: str, token: str, max_age: int = 86400):
    """Telegram WebApp initData imzosini tekshiradi. To'g'ri bo'lsa user dict qaytaradi."""
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
        got = pairs.pop("hash", "")
        check = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
        secret = hmac.new(b"WebAppData", token.encode(), hashlib.sha256).digest()
        calc = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc, got):
            return None
        if time.time() - int(pairs.get("auth_date", 0)) > max_age:
            return None
        return json.loads(pairs["user"])
    except Exception:  # noqa: BLE001
        return None


def create_app(ctx: dict) -> web.Application:
    db = ctx["db"]
    routes = web.RouteTableDef()

    def auth(request) -> dict:
        user = check_init_data(request.headers.get("X-Init-Data", ""), ctx["token"])
        if not user:
            raise web.HTTPUnauthorized()
        return user

    def admin(request) -> dict:
        user = auth(request)
        if user["id"] not in ctx["admins"]:
            raise web.HTTPForbidden()
        return user

    @routes.get("/")
    @routes.get("/health")
    async def health(_):
        return web.Response(text="ok")

    @routes.get("/app")
    async def page(_):
        return web.FileResponse(HTML_PATH)

    @routes.get("/api/me")
    async def me(request):
        u = auth(request)
        credits, free_left = ctx["get_balance"](u["id"])
        sub = db.execute("SELECT sub_until FROM users WHERE id=?", (u["id"],)).fetchone()[0]
        return web.json_response(
            {
                "id": u["id"],
                "name": u.get("first_name", ""),
                "credits": credits,
                "free_left": free_left,
                "sub_until": sub,
                "is_admin": u["id"] in ctx["admins"],
                "uzs_enabled": ctx["uzs_enabled"],
                "items": ctx["items"],
            }
        )

    @routes.post("/api/invoice")
    async def invoice(request):
        u = auth(request)
        body = await request.json()
        try:
            link = await ctx["make_invoice"](u["id"], body["item"], body["method"])
        except (KeyError, ValueError):
            raise web.HTTPBadRequest()
        return web.json_response({"link": link})

    @routes.get("/api/admin/stats")
    async def stats(request):
        admin(request)
        q = lambda sql: db.execute(sql).fetchone()[0] or 0  # noqa: E731
        return web.json_response(
            {
                "users": q("SELECT COUNT(*) FROM users"),
                "pages": q("SELECT SUM(total_pages) FROM users"),
                "subs": db.execute("SELECT COUNT(*) FROM users WHERE sub_until>?", (int(time.time()),)).fetchone()[0],
                "stars": q("SELECT SUM(stars) FROM payments WHERE currency='XTR'"),
                "uzs": q("SELECT SUM(stars) FROM payments WHERE currency='UZS'"),
            }
        )

    @routes.get("/api/admin/users")
    async def users(request):
        admin(request)
        s = request.query.get("q", "").strip()
        if s.isdigit():
            rows = db.execute("SELECT id,name,credits,total_pages,sub_until FROM users WHERE id=?", (int(s),))
        else:
            rows = db.execute(
                "SELECT id,name,credits,total_pages,sub_until FROM users WHERE name LIKE ? ORDER BY total_pages DESC LIMIT 50",
                (f"%{s}%",),
            )
        keys = ("id", "name", "credits", "pages", "sub_until")
        return web.json_response([dict(zip(keys, r)) for r in rows.fetchall()])

    @routes.post("/api/admin/grant")
    async def grant(request):
        admin(request)
        b = await request.json()
        ctx["add_credits"](int(b["user_id"]), int(b["pages"]))
        return web.json_response({"ok": True})

    @routes.post("/api/admin/broadcast")
    async def broadcast(request):
        admin(request)
        text = str((await request.json()).get("text", ""))[:3500]
        if not text:
            raise web.HTTPBadRequest()
        ids = [r[0] for r in db.execute("SELECT id FROM users")]

        async def run():
            for uid in ids:
                try:
                    await ctx["get_bot"]().send_message(uid, text)
                except Exception:  # noqa: BLE001
                    pass
                await asyncio.sleep(0.05)

        asyncio.create_task(run())
        return web.json_response({"queued": len(ids)})

    app = web.Application()
    app.add_routes(routes)
    return app
