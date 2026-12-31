"""`clgw`: administration CLI and internal role dispatcher for claude-gateway."""
import argparse
import asyncio
import getpass
import json
import sys
import urllib.request

from . import VERSION, envs, rpc, runtime
from .common import ETC, env_sock


def _role_envd(args):
    from . import envd
    envd.main(args[0])


def _role_egress(args):
    from . import egress
    egress.main(args[0])


def _role_gateway(_args):
    from . import gateway
    gateway.main()


def _role_hostadmin(_args):
    from . import hostadmin
    hostadmin.main()


def _show(value):
    print(json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True))


async def _call(name, op, params=None, timeout=180, on_event=None, inputs=None):
    try:
        client = await rpc.Client.connect(env_sock(name))
    except (OSError, asyncio.TimeoutError) as err:
        raise SystemExit('environment %s is not reachable (%s); try: clgw env status %s' % (
            name, getattr(err, 'strerror', None) or type(err).__name__, name))
    try:
        return await client.call(op, params or {}, on_event=on_event, inputs=inputs, timeout=timeout)
    except rpc.RpcError as err:
        raise SystemExit('%s failed: %s' % (op, err))
    finally:
        client.close()


def _read_proxy():
    if sys.stdin.isatty():
        return getpass.getpass('Egress proxy URL for this environment (not echoed): ')
    return sys.stdin.readline()


def _cmd_gateway(args):
    if args.action == 'status':
        print('service: %s' % envs.unit_state(envs.GATEWAY_UNIT))
        try:
            cfg = json.loads((ETC / 'gateway.json').read_text(encoding='utf-8'))
        except (OSError, ValueError) as err:
            raise SystemExit('no gateway configuration: %s' % err)
        host, _, port = cfg['listen'].rpartition(':')
        req = urllib.request.Request('http://%s:%s/admin/status' % (host, port),
                                     headers={'Authorization': 'Bearer ' + cfg['api_keys'][0]})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                _show(json.load(resp))
        except OSError as err:
            raise SystemExit('gateway not answering on %s: %s' % (cfg['listen'], err))
    else:
        envs.gateway(args.action)


def _cmd_runtime(args):
    if args.action == 'info':
        _show(runtime.info())
    elif args.action == 'install':
        _show(runtime.install(version=args.version))
    elif args.action == 'verify':
        _show(runtime.verify(full=bool(args.full)))


async def _run_interactive_login(name, method):
    inputs = asyncio.Queue()
    loop = asyncio.get_running_loop()
    reader_task = None

    def _stdin_loop():
        try:
            for line in sys.stdin:
                loop.call_soon_threadsafe(inputs.put_nowait, line)
        except Exception:
            pass

    if sys.stdin.isatty():
        import threading
        t = threading.Thread(target=_stdin_loop, daemon=True)
        t.start()
        reader_task = t

    def on_event(ev):
        kind = ev.get('type')
        if kind == 'browser_url':
            print('\nOpen this URL in your browser to sign in:\n\n  %s\n' % ev.get('url'), flush=True)
        elif kind == 'output':
            text = ev.get('text') or ''
            if text:
                sys.stdout.write(text)
                sys.stdout.flush()

    res = await _call(name, 'login', {'method': method}, timeout=960, on_event=on_event,
                      inputs=inputs if reader_task is not None else None)
    return res


def _cmd_env(args):
    act = args.action
    if act == 'list':
        _show(envs.listing())
        return
    if act == 'create':
        proxy = _read_proxy()
        entry = envs.create(
            args.name,
            proxy,
            max_workers=args.max_workers,
            memory_max=args.memory_max,
            cpu_quota=args.cpu_quota,
            allow_direct=bool(args.allow_direct),
            timezone=args.timezone,
            runtime_mode=args.runtime_mode,
            os_distro=args.os_distro,
        )
        _show(entry)
        return
    if act == 'update':
        if (args.max_workers is None and args.memory_max is None
                and args.cpu_quota is None and args.timezone is None
                and args.runtime_mode is None and args.os_distro is None):
            raise SystemExit('pass at least one of --max-workers, --memory-max, --cpu-quota, --timezone, --runtime-mode, --os-distro')
        entry = envs.update(
            args.name,
            max_workers=args.max_workers,
            memory_max=args.memory_max,
            cpu_quota=args.cpu_quota,
            timezone=args.timezone,
            runtime_mode=args.runtime_mode,
            os_distro=args.os_distro,
        )
        _show(entry)
        return
    if act == 'remove':
        if not args.yes:
            ans = input('Delete environment %s, its Claude sign-in, and its proxy binding? [y/N] ' % args.name)
            if ans.strip().lower() != 'y':
                raise SystemExit('aborted')
        envs.remove(args.name)
        print('removed environment %s' % args.name)
        return
    if act == 'proxy':
        envs.set_proxy(args.name, _read_proxy(), allow_direct=bool(args.allow_direct))
        print('updated egress proxy for %s' % args.name)
        return
    if act in ('restart', 'enable', 'disable'):
        envs.control(args.name, act)
        print('%s %s: ok' % (act, args.name))
        return
    if act == 'status':
        rows = [r for r in envs.listing() if r['name'] == args.name]
        if not rows:
            raise SystemExit('no environment named %s' % args.name)
        state = dict(rows[0])
        if state['env'] == 'active' and state['socket']:
            try:
                state['daemon'] = asyncio.run(_call(args.name, 'status', {'auth': bool(args.auth)}, timeout=60))
            except SystemExit as err:
                state['daemon_error'] = str(err)
        _show(state)
        return
    if act == 'ping':
        _show(asyncio.run(_call(args.name, 'ping', timeout=15)))
        return
    if act == 'probe':
        _show(asyncio.run(_call(args.name, 'probe', timeout=60)))
        return
    if act == 'models':
        _show(asyncio.run(_call(args.name, 'models', {}, timeout=60)))
        return
    if act == 'quota':
        _show(asyncio.run(_call(args.name, 'rate_limits', {}, timeout=60)))
        return
    if act == 'login':
        _show(asyncio.run(_run_interactive_login(args.name, args.method)))
        return
    if act == 'logout':
        _show(asyncio.run(_call(args.name, 'logout', {}, timeout=30)))
        return
    if act == 'run':
        text = args.text if args.text is not None else sys.stdin.read()

        def on_ev(ev):
            if ev.get('type') == 'text_delta':
                print(ev.get('delta', ''), end='', flush=True)
            elif ev.get('type') == 'thinking_delta':
                print(ev.get('delta', ''), end='', file=sys.stderr, flush=True)

        params = {
            'model': args.model,
            'system_prompt': args.system,
            'messages': [{'role': 'user', 'content': [{'type': 'text', 'text': text}]}],
            'effort': args.effort,
            'timeout': args.timeout or 300,
        }
        res = asyncio.run(_call(args.name, 'run', {k: v for k, v in params.items() if v is not None},
                                timeout=(args.timeout or 300) + 30, on_event=on_ev))
        print('\n--- stop: %s | usage: %s' % (res.get('stop_reason'), json.dumps(res.get('usage'))))


def _parser():
    p = argparse.ArgumentParser(prog='clgw', description='Claude gateway: isolated environments driven by official Claude Code CLI')
    p.add_argument('--version', action='version', version='clgw %s' % VERSION)
    sub = p.add_subparsers(dest='command', required=True)
    sub.add_parser('install', help='create base dirs, claude-gw user, clgw launcher, and systemd units')

    gw = sub.add_parser('gateway', help='front gateway (127.0.0.1:8793)').add_subparsers(dest='action', required=True)
    for a in ('init', 'key', 'start', 'stop', 'restart', 'status'):
        gw.add_parser(a)

    rt = sub.add_parser('runtime', help='official Claude Code native CLI runtime').add_subparsers(dest='action', required=True)
    rt.add_parser('info')
    rt_in = rt.add_parser('install')
    rt_in.add_argument('--version', help='pin exact Claude Code semver (or latest/stable)')
    rt_ver = rt.add_parser('verify')
    rt_ver.add_argument('--full', action='store_true')

    env = sub.add_parser('env', help='isolated per-account Claude environments').add_subparsers(dest='action', required=True)
    env.add_parser('list')
    c = env.add_parser('create')
    c.add_argument('name')
    c.add_argument('--max-workers', type=int)
    c.add_argument('--memory-max')
    c.add_argument('--cpu-quota')
    c.add_argument('--timezone')
    c.add_argument('--runtime-mode', choices=('docker', 'systemd'))
    c.add_argument('--os-distro', choices=('ubuntu', 'debian'))
    c.add_argument('--allow-direct', action='store_true')
    u = env.add_parser('update')
    u.add_argument('name')
    u.add_argument('--max-workers', type=int)
    u.add_argument('--memory-max')
    u.add_argument('--cpu-quota')
    u.add_argument('--timezone')
    u.add_argument('--runtime-mode', choices=('docker', 'systemd'))
    u.add_argument('--os-distro', choices=('ubuntu', 'debian'))
    r = env.add_parser('remove')
    r.add_argument('name')
    r.add_argument('--yes', action='store_true')
    px = env.add_parser('proxy')
    px.add_argument('name')
    px.add_argument('--allow-direct', action='store_true')
    for a in ('status', 'ping', 'probe', 'models', 'quota', 'logout', 'restart', 'enable', 'disable'):
        sp = env.add_parser(a)
        sp.add_argument('name')
        if a == 'status':
            sp.add_argument('--auth', action='store_true')
    lg = env.add_parser('login')
    lg.add_argument('name')
    lg.add_argument('--method', choices=('oauth', 'setup-token'), default='oauth')
    rn = env.add_parser('run')
    rn.add_argument('name')
    rn.add_argument('--text')
    rn.add_argument('--model', default='claude-sonnet-5-5')
    rn.add_argument('--system')
    rn.add_argument('--effort')
    rn.add_argument('--timeout', type=int)
    return p


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] in ('_envd', '_egress', '_gateway', '_hostadmin'):
        role = argv[0]
        rest = argv[1:]
        if role == '_envd':
            _role_envd(rest)
        elif role == '_egress':
            _role_egress(rest)
        elif role == '_gateway':
            _role_gateway(rest)
        elif role == '_hostadmin':
            _role_hostadmin(rest)
        return
    if argv and argv[0] == 'cli':
        argv = argv[1:]
    args = _parser().parse_args(argv)
    if args.command == 'install':
        envs.install_base()
    elif args.command == 'gateway':
        _cmd_gateway(args)
    elif args.command == 'runtime':
        _cmd_runtime(args)
    elif args.command == 'env':
        _cmd_env(args)
