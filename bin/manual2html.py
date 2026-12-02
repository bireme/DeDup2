"""Converts the DeDup2 user manual (.odt) into a styled HTML page.

usage: python3 bin/manual2html.py "doc/DeDup2 -  Manual do usuário.odt" src/main/resources/server/manual.html
"""
import html, re, sys, unicodedata, zipfile
import xml.etree.ElementTree as ET

NS = {
    'office': 'urn:oasis:names:tc:opendocument:xmlns:office:1.0',
    'text': 'urn:oasis:names:tc:opendocument:xmlns:text:1.0',
    'table': 'urn:oasis:names:tc:opendocument:xmlns:table:1.0',
    'style': 'urn:oasis:names:tc:opendocument:xmlns:style:1.0',
    'fo': 'urn:oasis:names:tc:opendocument:xmlns:xsl-fo-compatible:1.0',
    'xlink': 'http://www.w3.org/1999/xlink',
}
T, TB, ST, FO = ('{%s}' % NS[k] for k in ('text', 'table', 'style', 'fo'))

odt, out = sys.argv[1], sys.argv[2]
root = ET.fromstring(zipfile.ZipFile(odt).read('content.xml'))
body = root.find('office:body/office:text', NS)

# Paragraph and span styles: bold, italic, monospace (code).
bold, italic, mono = set(), set(), set()
for st in root.find('office:automatic-styles', NS):
    name = st.get(ST + 'name')
    tp = st.find('style:text-properties', NS)
    if tp is None:
        continue
    if tp.get(FO + 'font-weight') == 'bold': bold.add(name)
    if tp.get(FO + 'font-style') == 'italic': italic.add(name)
    if 'Mono' in (tp.get(ST + 'font-name') or ''): mono.add(name)
# Highlighted paragraphs (notes): a paragraph style with a background or a
# border that is not monospace.
note_styles = set()
for st in root.find('office:automatic-styles', NS):
    pp = st.find('style:paragraph-properties', NS)
    if pp is not None and st.get(ST + 'name') not in mono and (
            (pp.get(FO + 'background-color') not in (None, 'transparent')) or
            any(k.startswith(FO + 'border') and v != 'none' for k, v in pp.attrib.items())):
        note_styles.add(st.get(ST + 'name'))
ordered_lists = {ls.get(ST + 'name') for ls in root.iter(T + 'list-style')
                 if ls.find('text:list-level-style-number', NS) is not None}

esc = lambda s: html.escape(s, quote=False)


def inline(e, in_code=False):
    """Inline content of a paragraph, heading or span."""
    parts = [esc(e.text or '')]
    for c in e:
        tag = c.tag.split('}')[1]
        if tag == 's':
            parts.append(' ' * int(c.get(T + 'c', '1')))
        elif tag == 'tab':
            parts.append('    ' if in_code else ' ')
        elif tag == 'line-break':
            parts.append('\n' if in_code else '<br>')
        elif tag == 'span':
            style = c.get(T + 'style-name')
            content = inline(c, in_code or style in mono)
            if style in mono and not in_code: content = '<code>%s</code>' % content
            if style in bold: content = '<strong>%s</strong>' % content
            if style in italic: content = '<em>%s</em>' % content
            parts.append(content)
        elif tag == 'a':
            parts.append('<a href="%s">%s</a>' % (html.escape(c.get('{%s}href' % NS['xlink'], '')), inline(c, in_code)))
        elif tag in ('bookmark', 'bookmark-start', 'bookmark-end', 'soft-page-break', 'sequence-decls'):
            pass
        else:
            parts.append(inline(c, in_code))
        parts.append(esc(c.tail or ''))
    return ''.join(parts)


def slug(title, used):
    s = unicodedata.normalize('NFKD', title).encode('ascii', 'ignore').decode().lower()
    s = re.sub(r'[^a-z0-9]+', '-', s).strip('-') or 'secao'
    base, n = s, 2
    while s in used:
        s, n = '%s-%d' % (base, n), n + 1
    used.add(s)
    return s


def plain(markup):
    return html.unescape(re.sub(r'<[^>]+>', '', markup))


used_ids, toc, title, subtitle = set(), [], 'DeDup2 – Manual do usuário', ''


def paragraph(p, in_cell=False):
    style = p.get(T + 'style-name')
    content = inline(p, style in mono)
    if style in mono:
        return '<code>%s</code>' % content if in_cell else None
    if style in bold and not in_cell:
        content = '<strong>%s</strong>' % content
    if style in italic and not in_cell:
        content = '<em>%s</em>' % content
    return content


def block(children):
    """Converts a sequence of block elements, grouping code lines into <pre>."""
    global title, subtitle
    html_parts, code = [], []

    def flush():
        if code:
            html_parts.append('<pre><code>%s</code></pre>' % '\n'.join(code).strip('\n'))
            code.clear()

    for e in children:
        tag = e.tag.split('}')[1]
        style = e.get(T + 'style-name')
        if tag == 'p' and style in mono:
            code.append(inline(e, True))
            continue
        flush()
        if tag == 'h':
            level = int(e.get(T + 'outline-level', '1'))
            text = inline(e)
            ident = slug(plain(text), used_ids)
            if level <= 2:
                toc.append((level, ident, plain(text)))
            html_parts.append('<h%d id="%s">%s</h%d>' % (level + 1, ident, text, level + 1))
        elif tag == 'p':
            content = paragraph(e)
            if not plain(content).strip():
                continue
            if style == 'P1' and not toc:
                title = plain(content)
            elif style == 'P2' and not toc:
                subtitle = plain(content)
            elif style in note_styles or re.match(r'(<strong>)?\s*(Importante|Atenção|Cuidado|Observação|Dica|Nota)\b', content):
                cls = 'warn' if re.match(r'(<strong>)?\s*(Atenção|Cuidado)', content) else 'note'
                html_parts.append('<div class="%s">%s</div>' % (cls, content))
            else:
                html_parts.append('<p>%s</p>' % content)
        elif tag == 'list':
            html_parts.append(list_html(e))
        elif tag == 'table':
            html_parts.append(table_html(e))
    flush()
    return '\n'.join(html_parts)


def list_html(lst, style=None):
    style = lst.get(T + 'style-name') or style
    kind = 'ol' if style in ordered_lists else 'ul'
    items = []
    for item in lst.findall('text:list-item', NS):
        parts = []
        for c in item:
            if c.tag == T + 'list':
                parts.append(list_html(c, style))
            elif c.tag == T + 'p':
                parts.append(paragraph(c) or '<code>%s</code>' % inline(c, True))
        items.append('<li>%s</li>' % ''.join(parts))
    return '<%s>\n%s\n</%s>' % (kind, '\n'.join(items), kind)


def table_html(tbl):
    rows = []
    for group in tbl:
        header = group.tag == TB + 'table-header-rows'
        for row in (group.findall('table:table-row', NS) if header else [group] if group.tag == TB + 'table-row' else []):
            cells = []
            for cell in row.findall('table:table-cell', NS):
                content = '<br>'.join(filter(None, (
                    paragraph(c, True) if c.tag == T + 'p' else list_html(c) if c.tag == T + 'list' else ''
                    for c in cell)))
                span = cell.get(TB + 'number-columns-spanned')
                attr = ' colspan="%s"' % span if span and span != '1' else ''
                cells.append('<%s%s>%s</%s>' % ('th' if header else 'td', attr, content, 'th' if header else 'td'))
            rows.append('<tr>%s</tr>' % ''.join(cells))
    return '<table>\n%s\n</table>' % '\n'.join(rows)


content = block(list(body))

nav = []
for level, ident, text in toc:
    if level == 1:
        nav.append('  <a class="l1" href="#%s">%s</a>' % (ident, esc(text)))
    else:
        nav.append('  <a class="l2" href="#%s">%s</a>' % (ident, esc(text)))

page = '''<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<!-- Generated from "doc/DeDup2 -  Manual do usuário.odt". Edit the .odt and convert it again. -->
<style>
  :root {{
    --fg: #1f2933; --muted: #52606d; --line: #d9e2ec; --bg: #ffffff; --soft: #f5f7fa;
    --accent: #0b5cad; --accent-soft: #e6f0fa; --warn: #a15c00; --warn-soft: #fff4e0;
  }}
  * {{ box-sizing: border-box; }}
  html {{ scroll-behavior: smooth; }}
  body {{ margin: 0; font: 16px/1.6 "Liberation Sans", Arial, Helvetica, sans-serif; color: var(--fg); background: var(--bg); }}
  header {{ background: var(--accent); color: #fff; padding: 20px 24px; display: flex; align-items: center; gap: 20px; }}
  header h1 {{ margin: 0 0 6px; font-size: 28px; }}
  header p {{ margin: 0; opacity: .9; }}
  header .logo {{ flex: 0 0 auto; width: 96px; height: 96px; padding: 8px; border-radius: 50%;
                 background: #fff; box-shadow: 0 2px 10px rgba(0, 0, 0, .25); }}
  header .back {{ margin-left: auto; color: #fff; border: 1px solid rgba(255, 255, 255, .7); border-radius: 4px;
                 padding: 6px 12px; text-decoration: none; font-size: 14px; white-space: nowrap; }}
  header .back:hover {{ background: rgba(255, 255, 255, .15); }}
  @media (max-width: 600px) {{ header {{ flex-wrap: wrap; }} header .logo {{ width: 64px; height: 64px; padding: 5px; }} }}
  .layout {{ display: flex; max-width: 1200px; margin: 0 auto; }}
  nav {{ flex: 0 0 260px; padding: 24px 16px; position: sticky; top: 0; align-self: flex-start; max-height: 100vh; overflow-y: auto; }}
  nav a {{ display: block; color: var(--muted); text-decoration: none; padding: 3px 8px; border-radius: 4px; font-size: 14px; }}
  nav a.l1 {{ font-weight: bold; color: var(--fg); margin-top: 8px; }}
  nav a.l2 {{ padding-left: 20px; font-size: 13px; }}
  nav a:hover {{ background: var(--soft); color: var(--accent); }}
  main {{ flex: 1; min-width: 0; padding: 8px 24px 64px; }}
  h2 {{ margin-top: 40px; padding-bottom: 6px; border-bottom: 2px solid var(--line); }}
  h3 {{ margin-top: 32px; color: var(--accent); }}
  h4 {{ margin-top: 24px; }}
  code, pre {{ font-family: "Liberation Mono", Consolas, monospace; font-size: 14px; }}
  code {{ background: var(--soft); padding: 1px 5px; border-radius: 3px; }}
  pre {{ background: #1f2933; color: #e4e7eb; padding: 14px 16px; border-radius: 6px; overflow-x: auto; line-height: 1.45; }}
  pre code {{ background: none; padding: 0; color: inherit; }}
  table {{ border-collapse: collapse; width: 100%; margin: 12px 0; font-size: 15px; }}
  th, td {{ border: 1px solid var(--line); padding: 7px 10px; text-align: left; vertical-align: top; }}
  th {{ background: var(--soft); }}
  tr:nth-child(even) td {{ background: #fbfcfd; }}
  li {{ margin: 4px 0; }}
  .version {{ color: var(--muted); font-style: italic; }}
  .note {{ background: var(--accent-soft); border-left: 4px solid var(--accent); padding: 10px 14px; border-radius: 4px; margin: 14px 0; }}
  .warn {{ background: var(--warn-soft); border-left: 4px solid var(--warn); padding: 10px 14px; border-radius: 4px; margin: 14px 0; }}
  .top {{ position: fixed; right: 18px; bottom: 18px; background: var(--accent); color: #fff; text-decoration: none;
          border-radius: 50%; width: 40px; height: 40px; display: flex; align-items: center; justify-content: center;
          box-shadow: 0 2px 8px rgba(0, 0, 0, .25); font-size: 20px; }}
  footer {{ color: var(--muted); font-size: 13px; border-top: 1px solid var(--line); margin-top: 48px; padding-top: 12px; }}
  @media (max-width: 860px) {{ .layout {{ display: block; }} nav {{ position: static; max-height: none; }} }}
  @media print {{ nav, .top, header .back {{ display: none; }} header {{ background: none; color: var(--fg); }} pre {{ white-space: pre-wrap; }} }}
</style>
</head>
<body id="inicio">
<header>
  <img class="logo" src="DeDup2.png" alt="DeDup2: documento comparado com sua imagem no espelho">
  <div>
    <h1>{title}</h1>
    <p>{subtitle}</p>
  </div>
  <a class="back" href="./">Documentação dos serviços</a>
</header>

<div class="layout">
<nav>
{nav}
</nav>

<main>
{content}

<footer>
  DeDup2 – BIREME/OPAS/OMS. Página gerada a partir do arquivo <code>doc/DeDup2 -  Manual do usuário.odt</code>.
</footer>
</main>
</div>
<a class="top" href="#inicio" title="Voltar ao início">&uarr;</a>
</body>
</html>
'''.format(title=esc(title), subtitle=esc(subtitle), nav='\n'.join(nav), content=content)
open(out, 'w', encoding='utf-8').write(page)
print('títulos no índice:', len(toc), '| tamanho:', len(page))
