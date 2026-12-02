import re
from html import escape
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup


_UPLOAD_TOKEN = re.compile(r'[a-zA-Z0-9]+(?:\.[a-zA-Z0-9]+)?')
_CODE = re.compile(
    r'^[ ]{0,3}(?P<fence>(?P<marker>[`~])(?P=marker){2,})[^`\r\n]*\r?\n'
    r'.*?(?:^[ ]{0,3}(?P=fence)(?P=marker)*[ \t]*(?=\r?$)|\Z)'
    r'|(?<!`)(?P<ticks>`+)(?!`)[^\r\n]*?(?<!`)(?P=ticks)(?!`)',
    re.MULTILINE | re.DOTALL,
)
_INLINE_IMAGE = re.compile(
    r'(?P<prefix>(?<!\\)!\[(?:\\.|[^\\\]\r\n])*\]\([ \t]*)'
    r'(?P<url><[^<>\r\n]+>|(?:[^\s()<>]|\([^\s()<>]*\))+)'
    r'''(?=(?:[ \t]+(?:"[^"\r\n]*"|'[^'\r\n]*'))?[ \t]*\))'''
)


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
    """Rewrite inline Markdown and HTML image URLs outside code."""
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

    def rewrite_destination(match):
        original = match['url']
        bracketed = original.startswith('<') and original.endswith('>')
        url = original[1:-1] if bracketed else original
        normalized = absolute_url(url)
        replacement = f'<{normalized}>' if bracketed else normalized
        return match['prefix'] + replacement

    def rewrite_fragment(fragment):
        fragment = _INLINE_IMAGE.sub(rewrite_destination, fragment)
        if '<img' in fragment.lower():
            edits = _HTMLImageRewriter(fragment, absolute_url).edits
            for left, right, replacement in reversed(edits):
                fragment = fragment[:left] + replacement + fragment[right:]
        return fragment

    chunks = []
    start = 0
    for code in _CODE.finditer(markdown):
        chunks.extend((rewrite_fragment(markdown[start:code.start()]), code[0]))
        start = code.end()
    chunks.append(rewrite_fragment(markdown[start:]))
    return ''.join(chunks)
