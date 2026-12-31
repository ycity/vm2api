"""`agw`: the admin command line. Also the dispatcher for the long-running roles."""
import argparse
import asyncio
import json
import sys
import threading
import urllib.request

from . import VERSION, common, envs, rpc, runtime
from .common import env_sock, need_root


def _role_envd(args):
    from . import envd
    envd.main(args[0])


def _role_egress(args):
    from . import egress
    egress.main(args[0])


def _role_gateway(args):
    from . import gateway
    gateway.main()


def _role_hostadmin(_args):
    from . import hostadmin
    hostadmin.main()


def _vm2api(args):
    from . import vmcheck
    if args.action == 'status':
        vmcheck.status()
    elif args.action == 'check':
        sys.exit(vmcheck.check(source=args.source, dump=args.dump))
    elif args.action == 'adopt':
        envs.adopt(args.name, display_name=args.shown_as, proxy_id=args.proxy_id)
    elif args.action == 'forget':
        envs.vm2api_forget(args.name)


def _gateway(args):
    if args.action == 'status':
        from .common import ETC
        print('service: %s' % envs.unit_state(envs.GATEWAY_UNIT))
        try:
            config = json.loads((ETC / 'gateway.json').read_text())
        except (OSError, ValueError) as problem:
            raise SystemExit('no gateway configuration: %s' % problem)
        host, _, port = config['listen'].rpartition(':')
        request = urllib.request.Request('http://%s:%s/admin/status' % (host, port),
                                         headers={'Authorization': 'Bearer ' + config['api_keys'][0]})
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                _show(json.load(response))
        except OSError as problem:
            raise SystemExit('gateway not answering on %s: %s' % (config['listen'], problem))
    else:
        envs.gateway(args.action)


def _show(value):
    print(json.dumps(value, indent=1, ensure_ascii=False, sort_keys=True))


async def _call(name, op, params=None, timeout=180, on_event=None):
    try:
        client = await rpc.Client.connect(env_sock(name))
    except (OSError, asyncio.TimeoutError) as problem:
        raise SystemExit('environment %s is not reachable (%s); try: agw env status %s' % (
            name, getattr(problem, 'strerror', None) or type(problem).__name__, name))
    try:
        return await client.call(op, params, on_event=on_event, timeout=timeout)
    except rpc.RpcError as problem:
        raise SystemExit('%s failed: %s' % (op, problem))
    finally:
        client.close()


def _read_proxy(args):
    if sys.stdin.isatty():
        import getpass
        return getpass.getpass('Egress proxy for this environment (not echoed): ')
    return sys.stdin.readline()


def _status(args):
    rows = [row for row in envs.listing() if row['name'] == args.name]
    if not rows:
        raise SystemExit('no environment named %s' % args.name)
    state = dict(rows[0])
    if state['env'] == 'active' and state['socket']:
        try:
            state['daemon'] = asyncio.run(_call(args.name, 'status', {'auth': bool(args.auth)}, timeout=args.auth and 240 or 60))
        except SystemExit as problem:
            state['daemon_error'] = str(problem)
    _show(state)


def _probe(args):
    _show(asyncio.run(_call(args.name, 'probe')))


def _models(args):
    _show(asyncio.run(_call(args.name, 'models', timeout=300)))


def _ping(args):
    _show(asyncio.run(_call(args.name, 'ping')))


class _HiddenInput:
    """Echo off on the admin's terminal while the authorization code is pasted; nothing to do for a pipe."""

    def __enter__(self):
        self.saved = self.termios = None
        try:
            import termios
        except ImportError:
            return self
        self.termios = termios
        try:
            self.saved = termios.tcgetattr(sys.stdin.fileno())
            quiet = list(self.saved)
            quiet[3] &= ~termios.ECHO
            termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, quiet)
        except (termios.error, OSError, ValueError, AttributeError):
            self.saved = None
        return self

    def __exit__(self, *problem):
        if self.saved is not None:
            try:
                self.termios.tcsetattr(sys.stdin.fileno(), self.termios.TCSADRAIN, self.saved)
            except (self.termios.error, OSError, ValueError, AttributeError):
                pass


def _stdin_lines(queue, loop):
    """Runs in a daemon thread: the command must be able to exit while the terminal is still waiting for a line."""
    while True:
        line = sys.stdin.readline()
        try:
            loop.call_soon_threadsafe(queue.put_nowait, line if line else None)
        except RuntimeError:
            return
        if not line:
            return


async def _login(name):
    try:
        client = await rpc.Client.connect(env_sock(name))
    except (OSError, asyncio.TimeoutError) as problem:
        raise SystemExit('environment %s is not reachable (%s); try: agw env status %s' % (
            name, getattr(problem, 'strerror', None) or type(problem).__name__, name))
    inputs = asyncio.Queue()

    def on_event(event):
        kind = event.get('type')
        if kind == 'url':
            print('\nOpen this URL in your own browser, sign in with the account that belongs to environment %s,\n'
                  'then paste the authorization code (or the whole URL of the page you land on) and press Enter.\n'
                  'What you paste is not echoed.\n\n%s\n' % (name, event['url']), flush=True)
        elif kind == 'line':
            print('  [antigravity] %s' % event['text'], flush=True)
        elif kind == 'notice':
            print(event['text'], flush=True)
        elif kind == 'exit':
            print('login process exited with code %s' % event['code'], flush=True)
        elif kind == 'auth':
            auth = event['auth']
            if auth.get('signed_in') is True:
                print('sign-in state: signed in', flush=True)
            else:
                print('sign-in state: not signed in (%s)' % (auth.get('message') or auth.get('code') or auth.get('signed_in')), flush=True)

    with _HiddenInput():
        threading.Thread(target=_stdin_lines, args=(inputs, asyncio.get_running_loop()), daemon=True).start()
        try:
            return await client.call('login', {}, on_event=on_event, inputs=inputs, exclusive=True)
        except rpc.RpcError as problem:
            raise SystemExit('login failed: %s' % problem)
        finally:
            client.close()


def _set_proxy(args):
    previous = envs.set_proxy(args.name, _read_proxy(args))

    def check():
        """What the environment reaches through its egress, and as which address, in one line."""
        try:
            probe = asyncio.run(_call(args.name, 'probe', timeout=150))
            return '%s, exit address %s' % (probe.get('https'), probe.get('exit_ip'))
        except SystemExit as problem:
            return 'probe failed: %s' % problem

    result = check()
    if result.startswith('ok'):
        print('environment %s now leaves through the new egress (checked from inside: %s)' % (args.name, result))
        return
    if previous is None:
        raise SystemExit('the environment cannot reach the web through the new egress: %s' % result)
    envs.set_proxy(args.name, previous)
    raise SystemExit('the environment cannot reach the web through the new egress (%s); the previous egress is back (%s)'
                     % (result, check()))


def _do_login(args):
    result = asyncio.run(_login(args.name))
    if not (result or {}).get('auth', {}).get('signed_in'):
        sys.exit(1)


def _do_run(args):
    text = args.text if args.text is not None else sys.stdin.read()
    blocks = [{'type': 'text', 'text': text}]
    seen, usage = {}, []      # update kinds seen, and what the agent reported about usage
    def on_event(event):
        kind = event.get('type')
        if kind == 'update':
            update = event['update']
            case = update.get('sessionUpdate')
            seen[case] = seen.get(case, 0) + 1
            if case == 'agent_message_chunk':
                print(update.get('content', {}).get('text', ''), end='', flush=True)
            elif case == 'usage_update':
                usage.append(update)
            elif case in ('tool_call', 'tool_call_update'):
                print('\n[tool call] %s' % json.dumps(update, ensure_ascii=False)[:500], flush=True)
        elif kind == 'started':
            print('--- started on worker %s, model %s, rules as system appendix: %s' % (
                event.get('worker'), event.get('model'), event.get('system_append_accepted')), flush=True)
        elif kind == 'notice':
            print('--- %s' % event.get('text'), flush=True)
        elif kind == 'error':
            print('\n[error] %s: %s' % (event.get('code'), event.get('message')), flush=True)

    params = {'blocks': blocks, 'system_append': args.system_append, 'model': args.model, 'thought': args.thought,
              'timeout': args.timeout}
    result = asyncio.run(_call(args.name, 'run', {key: value for key, value in params.items() if value},
                               on_event=on_event, timeout=(args.timeout or 600) + 60))
    print('\n--- stop: %s' % result.get('stopReason'))
    print('--- prompt result: %s' % json.dumps(result.get('result'), ensure_ascii=False)[:900])
    print('--- updates: %s' % ', '.join('%s %d' % (name, count) for name, count in sorted(seen.items())))
    if usage:
        for item in usage:
            print('--- usage: %s' % json.dumps(item, ensure_ascii=False)[:900])


def _parser():
    parser = argparse.ArgumentParser(prog='agw', description='Antigravity gateway: one isolated environment per Google account')
    parser.add_argument('--version', action='version', version='agw %s' % VERSION)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('install', help='create base directories, the gateway account, the launcher and the gateway unit')
    gateway_commands = commands.add_parser('gateway', help='the front gateway (model APIs on 127.0.0.1)').add_subparsers(dest='action', required=True)
    gateway_commands.add_parser('init', help='create its configuration with a new API key, then enable and start it')
    gateway_commands.add_parser('key', help='print the API key')
    for label in ('start', 'stop', 'restart', 'status'):
        gateway_commands.add_parser(label)
    runtime_commands = commands.add_parser('runtime', help='the official CLI runtime').add_subparsers(dest='action', required=True)
    runtime_commands.add_parser('info', help='show the installed release')
    install = runtime_commands.add_parser('install', help='download the official release, verify and install it')
    install.add_argument('--version', help='refuse unless the official manifest offers exactly this version')
    verify = runtime_commands.add_parser('verify', help='check the installed binary against the install record')
    verify.add_argument('--full', action='store_true', help='also re-check the archive against the official SHA-512')
    environment = commands.add_parser('env', help='environments (one Google account each)').add_subparsers(dest='action', required=True)
    create = environment.add_parser('create', help='create an environment (the proxy is read from stdin or a hidden prompt)')
    create.add_argument('name')
    create.add_argument('--max-workers', help='resident CLI processes, default %d' % envs.DEFAULTS['max_workers'])
    create.add_argument('--memory-max', help='default %s' % envs.DEFAULTS['memory_max'])
    create.add_argument('--cpu-quota', help='default %s' % envs.DEFAULTS['cpu_quota'])
    create.add_argument('--timezone', help='IANA timezone, e.g. Asia/Singapore')
    create.add_argument('--runtime-mode', choices=('docker', 'systemd'))
    create.add_argument('--os-distro', choices=('ubuntu', 'debian'))
    upd = environment.add_parser('update', help='update limits, timezone, runtime mode, or OS distro')
    upd.add_argument('name')
    upd.add_argument('--max-workers', type=int)
    upd.add_argument('--memory-max')
    upd.add_argument('--cpu-quota')
    upd.add_argument('--timezone')
    upd.add_argument('--runtime-mode', choices=('docker', 'systemd'))
    upd.add_argument('--os-distro', choices=('ubuntu', 'debian'))
    upd.add_argument('--no-restart', action='store_true')
    remove = environment.add_parser('remove', help='delete the environment, its sign-in and its proxy binding')
    remove.add_argument('name')
    remove.add_argument('--yes', action='store_true', help='do not ask for confirmation')
    proxy = environment.add_parser('proxy', help='give the environment another egress proxy; its sign-in and profile stay '
                                                  '(the proxy is read from stdin or a hidden prompt)')
    proxy.add_argument('name')
    environment.add_parser('list', help='list environments')
    for label, help_text in (('status', 'state of the environment and its daemon'), ('probe', 'what the environment can see of the network and itself'),
                             ('models', 'models and settings the agent offers'), ('ping', 'reach the daemon'), ('restart', 'restart both units'),
                             ('enable', 'enable and start'), ('disable', 'disable and stop'), ('login', 'sign in to Google from inside the environment')):
        command = environment.add_parser(label, help=help_text)
        command.add_argument('name')
        if label == 'status':
            command.add_argument('--auth', action='store_true', help='also ask the agent whether it is signed in')
    run = environment.add_parser('run', help='send one prompt through the environment (diagnostics)')
    run.add_argument('name')
    run.add_argument('--text', help='prompt text; read from stdin when omitted')
    run.add_argument('--system-append')
    run.add_argument('--model')
    run.add_argument('--thought')
    run.add_argument('--timeout', type=int, help='seconds to wait for the answer')
    panel = commands.add_parser('vm2api', help='vm2api, which lists and schedules the environments as its Gemini host').add_subparsers(
        dest='action', required=True)
    panel.add_parser('status', help='what vm2api is told about the environments right now')
    check = panel.add_parser('check', help='whether the gateway and the installed vm2api still talk the same way; run it after a vm2api upgrade')
    check.add_argument('--source', help='measure a checkout of vm2api instead of the running control plane')
    check.add_argument('--dump', action='store_true', help='print what was measured about vm2api\'s client')
    adopt = panel.add_parser('adopt', help='have vm2api list and schedule an environment made with `agw env create`')
    adopt.add_argument('name')
    adopt.add_argument('--as', dest='shown_as', metavar='NAME', help='the name shown in the panel (default: the environment\'s name)')
    adopt.add_argument('--proxy-id', required=True, help='the id of the environment\'s egress proxy in vm2api')
    forget = panel.add_parser('forget', help='stop listing an environment to vm2api; it keeps working on its own')
    forget.add_argument('name')
    return parser


def main(argv):
    if len(argv) > 1 and argv[1] in ('envd', 'egress', 'gateway', 'hostadmin'):
        {'envd': _role_envd, 'egress': _role_egress, 'gateway': _role_gateway, 'hostadmin': _role_hostadmin}[argv[1]](argv[2:])
        return
    args = _parser().parse_args(argv[2:] if len(argv) > 1 and argv[1] == 'cli' else argv[1:])
    need_root()
    if args.command == 'install':
        envs.ensure_base()
    elif args.command == 'gateway':
        _gateway(args)
    elif args.command == 'runtime':
        try:
            if args.action == 'info':
                _show(runtime.verify())
            elif args.action == 'verify':
                _show(runtime.verify(full=args.full))
                print('runtime verified')
            else:
                runtime.install(pinned_version=args.version)
        except runtime.RuntimeProblem as problem:
            raise SystemExit(str(problem))
        except OSError as problem:
            raise SystemExit('download failed: %s' % problem)
    elif args.command == 'env':
        if args.action == 'create':
            envs.create(args.name, _read_proxy(args), max_workers=args.max_workers, memory_max=args.memory_max,
                        cpu_quota=args.cpu_quota, timezone=args.timezone or '', runtime_mode=args.runtime_mode,
                        os_distro=args.os_distro)
        elif args.action == 'update':
            if (args.max_workers is None and args.memory_max is None and args.cpu_quota is None
                    and args.timezone is None and args.runtime_mode is None and args.os_distro is None):
                raise SystemExit('pass at least one of --max-workers, --memory-max, --cpu-quota, --timezone, --runtime-mode, --os-distro')
            _show(envs.update(args.name, max_workers=args.max_workers, memory_max=args.memory_max,
                              cpu_quota=args.cpu_quota, timezone=args.timezone, runtime_mode=args.runtime_mode,
                              os_distro=args.os_distro, restart=not args.no_restart))
        elif args.action == 'remove':
            envs.remove(args.name, yes=args.yes)
        elif args.action == 'proxy':
            _set_proxy(args)
        elif args.action == 'list':
            _show(envs.listing())
        elif args.action in ('enable', 'disable'):
            envs.set_enabled(args.name, args.action == 'enable')
        elif args.action == 'restart':
            envs.restart(args.name)
        elif args.action == 'status':
            _status(args)
        elif args.action == 'probe':
            _probe(args)
        elif args.action == 'models':
            _models(args)
        elif args.action == 'ping':
            _ping(args)
        elif args.action == 'login':
            _do_login(args)
        elif args.action == 'run':
            _do_run(args)
    elif args.command == 'vm2api':
        _vm2api(args)
