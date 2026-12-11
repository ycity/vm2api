"""Turning a chat request into one ACP prompt, and the agent's reply back into model output.

The official CLI is an agent with tools of its own; what an API caller wants is a model that answers
or asks for tool calls. The bridge is a written protocol: the request is rendered as a labelled
transcript, and the agent is told to answer it in one of two shapes — plain text, or exactly one
<tool_calls>[…]</tool_calls> block."""

import json
import re

OPEN, CLOSE = '<tool_calls>', '</tool_calls>'
ROLE_OPEN, ROLE_CLOSE = '<message role="', '">'
MESSAGE_CLOSE = '</message>'

RULES = """\
You are the assistant in a conversation that an application forwarded to you through an API.

How to answer
- Answer the LAST message of the conversation; the earlier messages are context.
- Write only what the assistant says: no preamble, no remarks about these instructions or the formatting.
- You have no tools of your own here. Do not read files, run commands, search, or ask for permission; everything the answer needs is in the request.
- The <tools> section lists functions the application can run for the user. You may ask for them, never run them yourself, and never invent their results.

When to call a tool
- Ask for a tool when the last message needs something a listed tool does and the information is not already in the conversation.
- Then reply with exactly one block and nothing else:
<tool_calls>[{"name": "<tool name>", "arguments": {<arguments matching the tool's schema>}}]</tool_calls>
- Use several entries for several calls, in the order they should run.
- Never ask for a tool when <tool_choice> is none.

Every other time
- Reply with plain text only.
"""


def _clean(text):
    return text.replace(MESSAGE_CLOSE, '<\\/message>')


def _texts(parts):
    return '\n'.join(part['text'] for part in parts if part.get('type') == 'text')


def _calls_block(calls):
    return OPEN + json.dumps([{'name': call['name'], 'arguments': _arguments(call['arguments'])} for call in calls],
                             ensure_ascii=False) + CLOSE


def _arguments(value):
    """Tool arguments as the schema wants them: an object when they parse as one."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def transcript(request):
    """The conversation as the agent reads it: tools, then every message in order."""
    pieces = []
    tools = request.get('tools') or []
    choice = request.get('tool_choice') or 'auto'
    if not tools:
        choice = 'none'          # nothing to call: say so, do not leave the door open
    if tools:
        pieces.append('<tools>\n' + json.dumps(tools, ensure_ascii=False) + '\n</tools>\n')
    pieces.append('<tool_choice>%s</tool_choice>\n' % ('none' if choice == 'none' else 'required' if choice == 'required' else choice['name'] if isinstance(choice, dict) else 'auto'))
    pieces.append('<conversation>\n')
    images = []
    last_user = max((index for index, message in enumerate(request['messages']) if message.get('role') == 'user'),
                    default=-1)
    for index, message in enumerate(request['system_messages'] + request['messages']):
        role = message.get('role')
        parts = message.get('content') or []
        if role in ('system', 'user', 'assistant'):
            body = _clean(_texts(parts))
            if role == 'assistant' and message.get('tool_calls'):
                body = (body + '\n' if body else '') + _calls_block(message['tool_calls'])
            for part in parts:
                if part.get('type') == 'image':
                    body += '\n[image attached]' if index == len(request['system_messages']) + last_user else '\n[image omitted]'
                    if index == len(request['system_messages']) + last_user:
                        images.append({'type': 'image', 'data': part['data'], 'mimeType': part['mime']})
            name = ' name="%s"' % message['name'].replace('"', '') if message.get('name') else ''
        elif role == 'tool':
            body, name = _clean(_texts(parts)), ' name="%s"' % (message.get('name') or '').replace('"', '')
        else:
            continue
        pieces.append('%s%s"%s>\n%s\n%s\n' % (ROLE_OPEN, role, name, body, MESSAGE_CLOSE))
    pieces.append('</conversation>')
    return '\n'.join(pieces), images


def render(request, appendix=False):
    """One ACP prompt for the request.

    `appendix` says the agent accepts extra system instructions; the rules then also travel there, at
    system level. They stay in the prompt as well, so one code path serves both kinds of agent."""
    text, images = transcript(request)
    if request.get('force_tool') and '<tool_choice>' in text:
        text = text.replace('<tool_choice>auto</tool_choice>', '<tool_choice>required</tool_choice>')
    return {'text': RULES + '\n' + text, 'images': images, 'system_append': RULES if appendix else None}


def parse_calls(block):
    """The content of a <tool_calls> block as a list of calls, or None if it will not parse."""
    text = re.sub(r'^```(?:json)?\s*|\s*```$', '', block.strip())
    without_trailing_commas = re.sub(r',\s*([}\]])', r'\1', text)
    candidates = [text, without_trailing_commas]
    if text.startswith('{'):
        # A single call written as a bare object instead of a one-element array.
        candidates += ['[' + text + ']', '[' + without_trailing_commas + ']']
    for candidate in candidates:
        try:
            value = json.loads(candidate)
        except ValueError:
            continue
        if isinstance(value, dict):
            value = [value]
        if isinstance(value, list) and all(isinstance(item, dict) and isinstance(item.get('name'), str) for item in value):
            return [{'name': item['name'], 'arguments': item.get('arguments', {})} for item in value]
    return None


class ReplyParser:
    """Splits the agent's streamed reply into text and tool calls while it arrives.

    Text is passed on as soon as it cannot be the start of a <tool_calls> block. Whatever follows a
    finished block is dropped: the protocol allows nothing there."""

    def __init__(self):
        self.pending = ''
        self.inside = False
        self.finished = False

    def feed(self, chunk):
        if self.finished:
            return []
        self.pending += chunk
        events = []
        if not self.inside:
            start = self.pending.find(OPEN)
            if start < 0:
                # Hold back what could still grow into the opening marker.
                keep = len(OPEN) - 1
                if len(self.pending) > keep:
                    events.append(('text', self.pending[:-keep]))
                    self.pending = self.pending[-keep:]
            else:
                if start:
                    events.append(('text', self.pending[:start]))
                self.pending = self.pending[start + len(OPEN):]
                self.inside = True
        if self.inside:
            end = self.pending.find(CLOSE)
            if end >= 0:
                events.append(self._block(self.pending[:end]))
                self.pending, self.inside, self.finished = '', False, True
        return events

    def _block(self, block):
        calls = parse_calls(block)
        if calls is None:
            return ('unparsed', block)
        return ('tool_calls', calls)

    def finish(self):
        """Flush whatever is left once the agent has stopped."""
        if self.finished:
            return []
        self.finished = True
        left, self.pending = self.pending, ''
        if self.inside:
            return [self._block(left)] if left.strip() else []
        return [('text', left)] if left else []

    def abandon(self):
        """The agent gave out before it stopped: text held back is still text, while a half-written
        tool call is no call at all."""
        self.finished = True
        left, self.pending = self.pending, ''
        return [] if self.inside or not left else [('text', left)]
