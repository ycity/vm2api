#!/usr/bin/env python3
"""Deterministic fake Claude Code `stream-json` CLI for unit & integration tests.

Simulates the real official `claude` binary wire protocol:
- Parses `--model`, `--effort`, `--resume`, `--fork-session`, `--resume-session-at`, `--tools=`,
  `--strict-mcp-config`, `--permission-mode=default`, `--permission-prompt-tool=stdio`.
- Handles `control_request` (`initialize`, `set_model`, `apply_flag_settings`, `interrupt`,
  `mcp_message` notifications).
- Drives in-band SDK MCP (`initialize` -> `notifications/initialized` -> `tools/list` -> `tools/call`)
  and `can_use_tool` permission prompts with exact `tool_use_id`.
- Supports multi-turn, parallel identical-name tool calls, `thinking` + `signature_delta`,
  `rate_limit_event`, `resume` / `fork-session` transcript persistence, and built-in tool denial."""
import json
import os
import secrets
import sys
from pathlib import Path


def _send(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')
    sys.stdout.flush()


def _arg_val(argv, flag, default=''):
    prefix = flag + '='
    for i, a in enumerate(argv):
        if a.startswith(prefix):
            return a[len(prefix):]
        if a == flag and i + 1 < len(argv):
            return argv[i + 1]
    return default


def _state_dir():
    base = Path(os.environ.get('CLAUDE_CONFIG_DIR') or os.environ.get('HOME') or '/tmp') / 'fake_sessions'
    base.mkdir(parents=True, exist_ok=True)
    return base


def _load_session(sid):
    p = _state_dir() / ('%s.json' % sid)
    if p.is_file():
        return json.loads(p.read_text(encoding='utf-8'))
    return None


def _save_session(sid, doc):
    p = _state_dir() / ('%s.json' % sid)
    p.write_text(json.dumps(doc, ensure_ascii=False), encoding='utf-8')


def main():
    argv = sys.argv[1:]
    if '--version' in argv:
        print('2.1.357 (Fake Claude Code)')
        return
    if len(argv) >= 2 and argv[0] == 'auth' and argv[1] == 'status':
        print(json.dumps({
            'loggedIn': True,
            'authMethod': 'claude.ai',
            'email': 'fake@example.com',
            'subscriptionType': 'max',
        }))
        return
    if len(argv) >= 2 and argv[0] == 'auth' and argv[1] == 'logout':
        print('Logged out')
        return

    model = _arg_val(argv, '--model', 'claude-sonnet-5-5')
    effort = _arg_val(argv, '--effort', '')
    resume = _arg_val(argv, '--resume', '')
    fork = '--fork-session' in argv
    resume_at = _arg_val(argv, '--resume-session-at', '')

    history = []
    if resume:
        loaded = _load_session(resume)
        if loaded is None:
            sys.stderr.write('session %s not found\n' % resume)
            sys.exit(2)
        entries = list(loaded.get('entries') or [])
        if resume_at:
            cut = []
            for ent in entries:
                cut.append(ent)
                if ent.get('uuid') == resume_at:
                    break
            entries = cut
        history = entries
        session_id = ('fork_' + secrets.token_hex(4)) if fork else resume
    else:
        session_id = 'sess_' + secrets.token_hex(4)

    tools_catalog = []
    pending_ctrl = {}
    deferred_frames = []
    ctrl_seq = 0
    system_prompt = None
    in_band_server = None

    def next_req_id():
        nonlocal ctrl_seq
        ctrl_seq += 1
        return 'cli_req_%d' % ctrl_seq

    def read_line(use_deferred=True):
        if use_deferred and deferred_frames:
            return deferred_frames.pop(0)
        raw = sys.stdin.readline()
        if not raw:
            return None
        return json.loads(raw)

    def send_and_wait_control(req_body):
        rid = next_req_id()
        _send({'type': 'control_request', 'request_id': rid, 'request': req_body})
        while True:
            msg = read_line(use_deferred=False)
            if msg is None:
                sys.exit(0)
            if msg.get('type') == 'control_response':
                resp = msg.get('response') or {}
                if resp.get('request_id') == rid:
                    return resp
                deferred_frames.append(msg)
            elif msg.get('type') == 'control_request':
                handle_host_control(msg)
            else:
                deferred_frames.append(msg)

    def refresh_mcp_tools(srv):
        nonlocal tools_catalog
        r = send_and_wait_control({
            'subtype': 'mcp_message',
            'server_name': srv,
            'message': {'jsonrpc': '2.0', 'id': 'tl_' + next_req_id(), 'method': 'tools/list'},
        })
        mcp_resp = (r.get('response') or {}).get('mcp_response') or {}
        tools_catalog = list(((mcp_resp.get('result') or {}).get('tools')) or [])

    def handle_host_control(frame):
        nonlocal model, effort, system_prompt, in_band_server
        rid = frame.get('request_id')
        req = frame.get('request') or {}
        sub = req.get('subtype')
        if sub == 'initialize':
            system_prompt = req.get('systemPrompt')
            sdks = req.get('sdkMcpServers') or []
            _send({
                'type': 'control_response',
                'response': {
                    'subtype': 'success',
                    'request_id': rid,
                    'response': {
                        'models': [
                            {'value': 'claude-opus-5-5', 'displayName': 'Claude Opus 5.5'},
                            {'value': 'claude-sonnet-5-5', 'displayName': 'Claude Sonnet 5.5'},
                        ],
                        'account': {'email': 'fake@example.com'},
                    },
                },
            })
            _send({'type': 'system', 'subtype': 'init', 'session_id': session_id, 'model': model})
            if sdks:
                in_band_server = sdks[0]
                send_and_wait_control({
                    'subtype': 'mcp_message',
                    'server_name': in_band_server,
                    'message': {'jsonrpc': '2.0', 'id': 'mcp_init', 'method': 'initialize', 'params': {}},
                })
                send_and_wait_control({
                    'subtype': 'mcp_message',
                    'server_name': in_band_server,
                    'message': {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
                })
                refresh_mcp_tools(in_band_server)
            return
        if sub == 'set_model':
            model = str(req.get('model') or model)
            _send({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': rid, 'response': {}}})
            return
        if sub == 'apply_flag_settings':
            settings = req.get('settings') or {}
            if settings.get('effortLevel'):
                effort = str(settings['effortLevel'])
            _send({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': rid, 'response': {}}})
            return
        if sub == 'mcp_message':
            inner = req.get('message') or {}
            if inner.get('method') == 'notifications/tools/list_changed' and in_band_server:
                refresh_mcp_tools(in_band_server)
            return
        if sub == 'interrupt':
            _send({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': rid, 'response': {}}})
            return
        _send({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': rid, 'response': {}}})

    def emit_rate_limit():
        _send({
            'type': 'rate_limit_event',
            'session_id': session_id,
            'rate_limit_info': {
                'status': 'allowed',
                'rateLimitType': 'five_hour',
                'utilization': 0.12,
                'resetsAt': 1800000000,
            },
        })

    def emit_text_turn(reply_text, thinking_text='', cache_read=0, cache_create=100):
        mid = 'msg_' + secrets.token_hex(6)
        auuid = 'au_' + secrets.token_hex(6)
        idx = 0
        _send({
            'type': 'stream_event',
            'session_id': session_id,
            'event': {
                'type': 'message_start',
                'message': {
                    'id': mid, 'type': 'message', 'role': 'assistant', 'content': [],
                    'model': model, 'stop_reason': None, 'stop_sequence': None,
                    'usage': {
                        'input_tokens': 20,
                        'cache_creation_input_tokens': cache_create,
                        'cache_read_input_tokens': cache_read,
                        'output_tokens': 1,
                    },
                },
            },
        })
        content = []
        if thinking_text:
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_start', 'index': idx,
                'content_block': {'type': 'thinking', 'thinking': ''},
            }})
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_delta', 'index': idx,
                'delta': {'type': 'thinking_delta', 'thinking': thinking_text},
            }})
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_delta', 'index': idx,
                'delta': {'type': 'signature_delta', 'signature': 'sig_real_' + auuid},
            }})
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_stop', 'index': idx,
            }})
            content.append({'type': 'thinking', 'thinking': thinking_text, 'signature': 'sig_real_' + auuid})
            idx += 1

        _send({'type': 'stream_event', 'session_id': session_id, 'event': {
            'type': 'content_block_start', 'index': idx,
            'content_block': {'type': 'text', 'text': ''},
        }})
        half = max(1, len(reply_text) // 2)
        for chunk in (reply_text[:half], reply_text[half:]):
            if chunk:
                _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                    'type': 'content_block_delta', 'index': idx,
                    'delta': {'type': 'text_delta', 'text': chunk},
                }})
        _send({'type': 'stream_event', 'session_id': session_id, 'event': {
            'type': 'content_block_stop', 'index': idx,
        }})
        content.append({'type': 'text', 'text': reply_text})
        usage = {
            'input_tokens': 20,
            'cache_creation_input_tokens': cache_create,
            'cache_read_input_tokens': cache_read,
            'output_tokens': 15,
        }
        _send({'type': 'stream_event', 'session_id': session_id, 'event': {
            'type': 'message_delta',
            'delta': {'stop_reason': 'end_turn', 'stop_sequence': None},
            'usage': usage,
        }})
        _send({'type': 'stream_event', 'session_id': session_id, 'event': {'type': 'message_stop'}})
        _send({'type': 'assistant', 'uuid': auuid, 'session_id': session_id,
               'message': {'id': mid, 'model': model, 'role': 'assistant', 'content': content,
                           'stop_reason': 'end_turn', 'usage': usage}})
        emit_rate_limit()
        _send({'type': 'result', 'subtype': 'success', 'is_error': False, 'session_id': session_id,
               'result': reply_text, 'usage': usage})
        history.append({'role': 'assistant', 'uuid': auuid, 'text': reply_text})
        _save_session(session_id, {'session_id': session_id, 'entries': history})

    def run_tool_sequence(calls, final_prefix=''):
        mid = 'msg_' + secrets.token_hex(6)
        auuid = 'au_' + secrets.token_hex(6)
        _send({
            'type': 'stream_event', 'session_id': session_id,
            'event': {
                'type': 'message_start',
                'message': {'id': mid, 'type': 'message', 'role': 'assistant', 'content': [],
                            'model': model, 'stop_reason': None, 'stop_sequence': None,
                            'usage': {'input_tokens': 30, 'cache_creation_input_tokens': 50,
                                      'cache_read_input_tokens': 0, 'output_tokens': 1}},
            },
        })
        content = []
        for idx, (tid, wire_name, args_dict) in enumerate(calls):
            full_name = 'mcp__%s__%s' % (in_band_server or 't', wire_name)
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_start', 'index': idx,
                'content_block': {'type': 'tool_use', 'id': tid, 'name': full_name, 'input': {}},
            }})
            raw = json.dumps(args_dict, ensure_ascii=False)
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_delta', 'index': idx,
                'delta': {'type': 'input_json_delta', 'partial_json': raw},
            }})
            _send({'type': 'stream_event', 'session_id': session_id, 'event': {
                'type': 'content_block_stop', 'index': idx,
            }})
            content.append({'type': 'tool_use', 'id': tid, 'name': full_name, 'input': args_dict})
        usage = {'input_tokens': 30, 'cache_creation_input_tokens': 50, 'cache_read_input_tokens': 0, 'output_tokens': 25}
        _send({'type': 'stream_event', 'session_id': session_id, 'event': {
            'type': 'message_delta', 'delta': {'stop_reason': 'tool_use', 'stop_sequence': None}, 'usage': usage,
        }})
        _send({'type': 'stream_event', 'session_id': session_id, 'event': {'type': 'message_stop'}})
        _send({'type': 'assistant', 'uuid': auuid, 'session_id': session_id,
               'message': {'id': mid, 'model': model, 'role': 'assistant', 'content': content,
                           'stop_reason': 'tool_use', 'usage': usage}})

        # Now send can_use_tool for all calls (as real Claude CLI does!), await allows, then call MCP
        results_seen = []
        # Send all can_use_tool requests upfront so gateway parks them in parallel
        req_map = {}
        for tid, wire_name, args_dict in calls:
            full_name = 'mcp__%s__%s' % (in_band_server or 't', wire_name)
            rid = next_req_id()
            req_map[rid] = (tid, wire_name, args_dict)
            _send({
                'type': 'control_request',
                'request_id': rid,
                'request': {
                    'subtype': 'can_use_tool',
                    'tool_name': full_name,
                    'tool_use_id': tid,
                    'input': args_dict,
                },
            })

        remaining = dict(req_map)
        while remaining:
            msg = read_line()
            if msg is None:
                sys.exit(0)
            if msg.get('type') == 'control_response':
                resp = msg.get('response') or {}
                rid = resp.get('request_id')
                if rid in remaining:
                    tid, wire_name, args_dict = remaining.pop(rid)
                    decision = resp.get('response') or {}
                    if decision.get('behavior') == 'allow':
                        mcp_r = send_and_wait_control({
                            'subtype': 'mcp_message',
                            'server_name': in_band_server or 't',
                            'message': {
                                'jsonrpc': '2.0',
                                'id': 'call_' + tid,
                                'method': 'tools/call',
                                'params': {'name': wire_name, 'arguments': args_dict},
                            },
                        })
                        inner = (mcp_r.get('response') or {}).get('mcp_response') or {}
                        cblocks = (inner.get('result') or {}).get('content') or []
                        ctext = ''.join(b.get('text', '') for b in cblocks if isinstance(b, dict))
                        results_seen.append('%s=%s' % (tid, ctext))
            elif msg.get('type') == 'control_request':
                handle_host_control(msg)

        emit_text_turn(
            '%s%s' % (final_prefix, ';'.join(results_seen)),
            thinking_text='processed tool outputs',
            cache_read=500,
            cache_create=20,
        )

    # Main loop
    while True:
        frame = read_line()
        if frame is None:
            break
        ftype = frame.get('type')
        if ftype == 'control_request':
            handle_host_control(frame)
        elif ftype == 'user':
            msg = frame.get('message') or {}
            content = msg.get('content') or []
            user_text = ''
            if isinstance(content, str):
                user_text = content
            elif isinstance(content, list):
                user_text = '\n'.join(str(b.get('text') or '') for b in content if isinstance(b, dict) and b.get('type') == 'text')
            history.append({'role': 'user', 'text': user_text})
            cached = 400 if len(history) > 1 else 0

            if 'TRIGGER_BUILTIN_BASH' in user_text:
                # Test that gateway denies unexpected built-in tools fail-closed
                r = send_and_wait_control({
                    'subtype': 'can_use_tool',
                    'tool_name': 'Bash',
                    'tool_use_id': 'toolu_builtin_1',
                    'input': {'command': 'id'},
                })
                beh = ((r.get('response') or {}).get('behavior')) or 'unknown'
                emit_text_turn('builtin_behavior=%s' % beh, cache_read=cached)
            elif 'TRIGGER_PARALLEL_TOOLS' in user_text and tools_catalog:
                wname = tools_catalog[0]['name']
                run_tool_sequence([
                    ('toolu_p1', wname, {'cmd': 'echo same'}),
                    ('toolu_p2', wname, {'cmd': 'echo same'}),
                ], final_prefix='parallel:')
            elif 'TRIGGER_TOOL' in user_text and tools_catalog:
                wname = tools_catalog[0]['name']
                run_tool_sequence([('toolu_single_1', wname, {'cmd': 'uname -m'})], final_prefix='single:')
            elif 'ECHO_STATE' in user_text:
                tool_names = [t['name'] for t in tools_catalog]
                emit_text_turn(
                    'sid=%s|hist=%d|model=%s|effort=%s|tools=%s|fork=%s|at=%s' % (
                        session_id, len(history), model, effort, ','.join(tool_names),
                        '1' if fork else '0', resume_at,
                    ),
                    thinking_text='checking state',
                    cache_read=cached,
                )
            else:
                emit_text_turn(
                    'echo:%s|model=%s|hist=%d' % (user_text.strip(), model, len(history)),
                    thinking_text='thinking about ' + user_text.strip()[:20],
                    cache_read=cached,
                )


if __name__ == '__main__':
    main()
