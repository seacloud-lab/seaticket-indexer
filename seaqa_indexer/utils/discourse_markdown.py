import re
from html import escape
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
from tree_sitter import Language, Parser
import tree_sitter_markdown


_BLOCK_LANGUAGE = Language(tree_sitter_markdown.language())
_INLINE_LANGUAGE = Language(tree_sitter_markdown.inline_language())
_UPLOAD_TOKEN = re.compile(r'[a-zA-Z0-9]+(?:\.[a-zA-Z0-9]+)?')


def _walk(root):
    nodes = [root]
    while nodes:
        node = nodes.pop()
        yield node
        nodes.extend(reversed(node.named_children))


def _child(node, kind):
    return next((child for child in node.named_children if child.type == kind), None)


def _reference_key(label):
    return ' '.join(label.text[1:-1].decode().split()).casefold()


class _HTMLImageRewriter(HTMLParser):
    def __init__(self, fragment, absolute_url):
        super().__init__()
        self.absolute_url = absolute_url
        self.code_depth = 0
        self.edits = []
        self.line_starts = [0] + [match.end() for match in re.finditer('\n', fragment)]
        self.feed(fragment)

    def handle_starttag(self, tag, attrs):
        if tag in ('pre', 'code'):
            self.code_depth += 1
        if tag != 'img' or self.code_depth:
            return
        old_src = dict(attrs).get('src')
        if not old_src:
            return
        new_src = self.absolute_url(old_src)
        if old_src == new_src:
            return
        original = self.get_starttag_text()
        attributes = ''.join(
            f' {name}' if value is None else f' {name}="{escape(new_src if name == "src" else value, quote=True)}"'
            for name, value in attrs
        )
        line, column = self.getpos()
        start = self.line_starts[line - 1] + column
        self.edits.append((start, start + len(original), f'<img{attributes}>'))

    def handle_endtag(self, tag):
        if tag in ('pre', 'code') and self.code_depth:
            self.code_depth -= 1


def normalize_image_urls(markdown, forum_url, cooked=''):
    """Rewrite image destinations without reserializing the Markdown."""
    source = markdown.encode()
    uploads = None

    def absolute_url(value):
        nonlocal uploads
        if value.startswith('upload://'):
            token = value.removeprefix('upload://')
            if not _UPLOAD_TOKEN.fullmatch(token):
                return value
            if uploads is None:
                uploads = {
                    img['data-base62-sha1']: img['src']
                    for img in BeautifulSoup(cooked or '', 'html.parser').select('img[data-base62-sha1][src]')
                    if img['src'] and not img['src'].startswith('upload://')
                }
            target = uploads.get(token.split('.', 1)[0], f'uploads/short-url/{token}')
            return urljoin(forum_url, target)
        try:
            if not urlsplit(value).scheme:
                return urljoin(forum_url, value)
        except ValueError:
            pass
        return value

    edits = {}

    def rewrite_destination(node, offset=0):
        original = node.text.decode()
        bracketed = original.startswith('<') and original.endswith('>')
        url = original[1:-1] if bracketed else original
        if not url:
            return
        normalized = absolute_url(url)
        if normalized != url:
            replacement = f'<{normalized}>' if bracketed else normalized
            edits[(offset + node.start_byte, offset + node.end_byte)] = replacement.encode()

    def rewrite_html(node, offset=0):
        if b'<img' not in node.text.lower():
            return
        fragment = node.text.decode()
        anchor = offset + node.start_byte
        for left, right, replacement in _HTMLImageRewriter(fragment, absolute_url).edits:
            edits[(anchor + len(fragment[:left].encode()), anchor + len(fragment[:right].encode()))] = replacement.encode()

    references = {}
    image_references = set()
    inline_parser = Parser(_INLINE_LANGUAGE)
    for block in _walk(Parser(_BLOCK_LANGUAGE).parse(source).root_node):
        if block.type == 'link_reference_definition':
            label = _child(block, 'link_label')
            destination = _child(block, 'link_destination')
            if label is not None and destination is not None:
                references.setdefault(_reference_key(label), destination)
        elif block.type == 'inline':
            for inline in _walk(inline_parser.parse(block.text).root_node):
                if inline.type == 'image':
                    destination = _child(inline, 'link_destination')
                    if destination is not None:
                        rewrite_destination(destination, block.start_byte)
                    else:
                        label = _child(inline, 'link_label') or _child(inline, 'image_description')
                        if label is not None:
                            key = (_reference_key(label) if label.type == 'link_label'
                                   else ' '.join(label.text.decode().split()).casefold())
                            image_references.add(key)
                elif inline.type == 'html_tag':
                    rewrite_html(inline, block.start_byte)
        elif block.type == 'html_block':
            rewrite_html(block)

    for key in image_references & references.keys():
        rewrite_destination(references[key])

    if not edits:
        return markdown
    chunks = []
    start = 0
    for (left, right), replacement in sorted(edits.items()):
        chunks.extend((source[start:left], replacement))
        start = right
    chunks.append(source[start:])
    return b''.join(chunks).decode()
