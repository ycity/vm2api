"""Pieces every inbound protocol shares: the folded reply, errors, server-sent events."""
import json
import time
import uuid


class ApiError(Exception):
    """An error as the calling protocol reports it. `kind` is the lower-case reason clients match on."""

    def __init__(self, status, message, kind='api_error', param=None):
        super().__init__(message)
        self.status = status
        self.kind = kind
        self.param = param


class Reply:
    """A finished answer: the assistant's text, the tool calls it asked for, usage, why it stopped.

    `usage` is token usage when the agent measured it. `context` is how full the agent says the
    context window is once the turn is over; the official CLI reports that and no token usage."""

    def __init__(self):
        self.text = ''
        self.thought = ''
        self.tool_calls = []
        self.usage = None
        self.context = None
        self.stop = 'end_turn'

    def apply(self, event):
        kind, value = event
        if kind == 'text':
            self.text += value
        elif kind == 'thought':
            self.thought += value
        elif kind == 'tool_calls':
            self.tool_calls.extend(value)
        elif kind == 'usage':
            self.usage = value
        elif kind == 'context':
            self.context = value
        elif kind == 'stop':
            self.stop = value
        elif kind == 'unparsed':
            self.text += value


def new_id(prefix):
    return '%s_%s' % (prefix, uuid.uuid4().hex[:24])


def now():
    return int(time.time())


def sse(event, data):
    """One server-sent event; `event` may be None for streams that use data-only frames."""
    text = json.dumps(data, ensure_ascii=False)
    return (('event: %s\n' % event) if event else '').encode() + ('data: %s\n\n' % text).encode()


def estimate_tokens(*texts):
    """A rough count for protocols that ask for one before generating: one token per character of a
    script without spaces (Chinese, Japanese, Korean and the like), one per four other characters."""
    wide = narrow = 0
    for text in texts:
        for char in text:
            if ord(char) >= 0x2E80:
                wide += 1
            else:
                narrow += 1
    return max(1, wide + narrow // 4)


def token_counts(result, request):
    """(prompt, completion) for a reply.

    Measured when the agent reported token usage: it states the counts of a turn with the result of that
    turn. Without them, all the official CLI has said by then is how full the context window is, its own
    preamble (some 9,000 tokens) included; that total minus the answer is taken as the prompt. Without
    either, both sides are estimated."""
    if result.usage:
        return result.usage.get('prompt') or 0, result.usage.get('completion') or 0
    arguments = ''.join(call['arguments'] for call in result.tool_calls)
    completion = estimate_tokens(result.text + arguments)
    if result.context:
        return max(1, result.context - completion), completion
    spoken = ''.join(part.get('text', '') for message in request['messages'] for part in message.get('content', []))
    return estimate_tokens(spoken + arguments), completion
