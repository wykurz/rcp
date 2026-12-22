"""Build the RCP landing page and reports beside optional CI benchmark history."""

import argparse
import html
from html.parser import HTMLParser
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
from string import Template
import sys
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from markdown_it import MarkdownIt

# support direct script execution as well as imports from the repository root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from benchmarks.site import read_theme


REPOSITORY = 'https://github.com/wykurz/rcp'
ASSETS = Path(__file__).with_name('report-site')


def relative_url(target, page):
    return Path(os.path.relpath(target, page.parent)).as_posix()


def site_header(route, *, has_aws_history=False):
    """Share navigation while keeping landing-page anchors in the current document."""
    home = '' if route == Path('index.html') else relative_url(Path('index.html'), route)
    return Template((ASSETS / 'header.html').read_text(encoding='utf-8')).substitute(
        home=home, logo=relative_url(Path('assets/logo.svg'), route),
        reports=relative_url(Path('reports/index.html'), route), repository=REPOSITORY,
        aws_benchmarks=(f'<a href="{relative_url(Path("aws-benchmarks/index.html"), route)}">AWS benchmarks</a>'
                        if has_aws_history else ''),
    )


def featured_measurements(source):
    """Read featured values from the report's checked tables, including their workload context."""
    tokens = MarkdownIt('commonmark').enable('table').parse(source.read_text(encoding='utf-8'))
    rows, section, cells = [], '', None
    for index, token in enumerate(tokens):
        if token.type == 'heading_open':
            section = tokens[index + 1].content
        elif token.type == 'table_open':
            columns = None
        elif token.type == 'tr_open':
            cells = []
        elif token.type == 'inline' and cells is not None:
            cells.append(token.content)
        elif token.type == 'tr_close':
            if columns is None:
                columns = cells
            else:
                rows.append((section, dict(zip(columns, cells, strict=True))))
            cells = None
    def value(column, match, section=None):
        matches = [row[column] for heading, row in rows if column in row
                   and (section is None or heading == section)
                   and all(row.get(key) == expected for key, expected in match.items())]
        if len(matches) != 1:
            raise ValueError(f'Missing or ambiguous landing-page measurement in {source.name}: {section}, {match}, {column}')
        return matches[0]
    def seconds(match, section):
        value_text = value('Wall time (s)', match, section)
        try:
            result = float(value_text.replace(',', ''))
        except ValueError:
            result = math.nan
        if not math.isfinite(result) or result <= 0:
            raise ValueError(f'Invalid landing-page measurement in {source.name}: {value_text}')
        return result
    minutes = {f'{filesystem}_{tool}': seconds({'File size': '1 MB', 'Recipe': recipe},
                                             f'Local {filesystem.title()} summary') / 60
               for filesystem in ('lustre', 'weka')
               for tool, recipe in (('rcp', 'rcp auto'), ('dcp', 'dcp · 32 ranks'))}
    scale = math.ceil(max(minutes.values()) / 50) * 50
    featured = {key: f'{number:.1f}' for key, number in minutes.items()}
    featured.update({f'{key}_width': f'{number / scale * 100:.1f}' for key, number in minutes.items()})
    featured.update(scale=scale, midpoint=f'{scale / 2:g}',
                    files=html.escape(value('Regular files', {'File size': '1 MB'})),
                    total_bytes=html.escape(value('Total file bytes', {'File size': '1 MB'})))
    linux = {tool: f"{seconds({'Scope': 'Local', 'Recipe': recipe}, '5 Linux source tree'):.1f}"
             for tool, recipe in (('rcp', 'rcp auto'), ('cp', 'cp'))}
    if linux['rcp'] == linux['cp']:
        featured['linux_comparison'] = f"local rcp and cp both take about {linux['rcp']} seconds"
    else:
        featured['linux_comparison'] = f"local rcp takes about {linux['rcp']} seconds and cp about {linux['cp']} seconds"
    return featured


def redirect_script(target, *, run_links_only=False):
    """Keep existing job-summary bookmarks, including their query strings and fragments."""
    condition = "location.hash.startsWith('#run-')" if run_links_only else 'true'
    return f'''<script id="legacy-dashboard">
(() => {{
  function redirect() {{
    if ({condition}) location.replace({json.dumps(target)} + location.search + location.hash);
  }}
  redirect();
  window.addEventListener('hashchange', redirect);
}})();
</script>'''


def landing_page(root, routes, has_dashboard, has_aws_history=False):
    """Render the project introduction with links to its maintained performance reports."""
    report_links = {}
    for key, name in (('reports', 'README'), ('performance', 'performance'), ('results', 'performance-results')):
        source = root / f'docs/reports/{name}.md'
        if source not in routes:
            raise ValueError(f'Missing landing-page report: {name}.md')
        report_links[key] = relative_url(routes[source], Path('index.html'))
    return Template((ASSETS / 'landing.html').read_text(encoding='utf-8')).substitute(
        theme=read_theme(), header=site_header(Path('index.html'), has_aws_history=has_aws_history), repository=REPOSITORY,
        legacy_redirect=redirect_script('ci-benchmarks/index.html', run_links_only=True) if has_dashboard else '',
        **report_links, **featured_measurements(root / 'docs/reports/performance.md'),
    )


class RepositoryLinks(HTMLParser):
    """Send generated navigation through the same Markdown section checks as report links."""
    def __init__(self, page, root):
        super().__init__()
        self.root = root
        self.sections = []
        self.feed(page)

    def handle_starttag(self, tag, attrs):
        if tag == 'a':
            self.add_link(dict(attrs).get('href', ''))

    def add_link(self, value):
        url = urlsplit(value)
        if not url.fragment:
            return
        base = urlunsplit((url.scheme, url.netloc, url.path.rstrip('/'), '', ''))
        if base == REPOSITORY:
            target = self.root / 'README.md'
        elif base.startswith(REPOSITORY + '/blob/main/') and url.path.endswith('.md'):
            target = (self.root / unquote(base.removeprefix(REPOSITORY + '/blob/main/'))).resolve()
        else:
            return
        if not target.is_relative_to(self.root) or not target.is_file():
            raise ValueError(f'Missing repository reference: {value}')
        self.sections.append((target, unquote(url.fragment), value))


def walk(tokens):
    for token in tokens:
        yield token
        if token.children:
            yield from walk(token.children)


def heading_ids(tokens, reserved=()):
    """Use the same heading slugs for rendered navigation and Markdown link checks."""
    seen = set(reserved)
    for index, token in enumerate(tokens):
        if token.type != 'heading_open':
            continue
        text = ''.join(child.content for child in tokens[index + 1].children
                       if child.type in {'text', 'code_inline'})
        base = re.sub(r'[^\w\s-]', '', text.lower()).replace(' ', '-')
        slug, suffix = base, 0
        while slug in seen:
            suffix += 1
            slug = f'{base}-{suffix}'
        seen.add(slug)
        yield token, text, slug


def render(source, root, route, routes, *, has_aws_history=False):
    """Resolve Markdown references and render a page with working heading navigation."""
    parser = MarkdownIt('commonmark', {'html': False}).enable('table')
    tokens = parser.parse(source.read_text(encoding='utf-8'))
    assets = {}
    sections = []
    repository_links = RepositoryLinks('', root)
    toc = []
    seen = {'report-content', 'top'}
    title = None
    for token, text, slug in heading_ids(tokens, seen):
        seen.add(slug)
        token.attrSet('id', slug)
        if token.tag == 'h1' and title is None:
            title = text
        if token.tag in {'h2', 'h3'}:
            toc.append(f'<li class="level-{token.tag}"><a href="#{html.escape(slug)}">{html.escape(text)}</a></li>')
    for index, token in enumerate(tokens):
        if token.type == 'paragraph_open' and tokens[index + 1].type == 'inline':
            if any(child.type == 'image' for child in tokens[index + 1].children):
                token.attrSet('class', 'figure')
    for token in walk(tokens):
        attribute = 'src' if token.type == 'image' else 'href' if token.type == 'link_open' else None
        if attribute is None:
            continue
        value = token.attrGet(attribute)
        url = urlsplit(value)
        if token.type == 'image' and (url.scheme or url.netloc or not url.path):
            raise ValueError(f'Report images must be local SVG files under docs/reports: {value}')
        if url.scheme or url.netloc:
            repository_links.add_link(value)
            continue
        if not url.path:
            if url.fragment:
                sections.append((source, unquote(url.fragment), value))
            continue
        target = (source.parent / unquote(url.path)).resolve()
        if not target.is_relative_to(root) or not target.exists():
            raise ValueError(f'Missing report reference in {source.name}: {value}')
        if token.type == 'image':
            if target.suffix != '.svg' or not target.is_relative_to(root / 'docs/reports'):
                raise ValueError(f'Report images must be local SVG files under docs/reports: {value}')
            destination = Path('reports') / target.relative_to(root / 'docs/reports')
            assets[destination] = target
            rewritten = relative_url(destination, route)
        elif target in routes:
            rewritten = relative_url(routes[target], route)
            if url.fragment:
                sections.append((target, unquote(url.fragment), value))
        else:
            kind = 'tree' if target.is_dir() else 'blob'
            rewritten = f'{REPOSITORY}/{kind}/main/{quote(target.relative_to(root).as_posix())}'
            if url.fragment and target.suffix.lower() == '.md':
                sections.append((target, unquote(url.fragment), value))
        parsed = urlsplit(rewritten)
        token.attrSet(attribute, urlunsplit((parsed.scheme, parsed.netloc, parsed.path, url.query, url.fragment)))
    if not title:
        raise ValueError(f'Report needs a level-one title: {source}')
    image_rule = parser.renderer.rules['image']
    parser.renderer.rules['image'] = lambda items, index, options, env: (
        f'<a class="figure-link" href="{html.escape(items[index].attrGet("src"), quote=True)}" title="Open full-size SVG">'
        + image_rule(items, index, options, env) + '</a>'
    )
    parser.renderer.rules['table_open'] = lambda *_: '<div class="table-scroll"><table>\n'
    parser.renderer.rules['table_close'] = lambda *_: '</table></div>\n'
    body = parser.renderer.render(tokens, parser.options, {})
    source_url = f'{REPOSITORY}/blob/main/{quote(source.relative_to(root).as_posix())}'
    header = site_header(route, has_aws_history=has_aws_history)
    repository_links.feed(header)
    sections.extend(repository_links.sections)
    page = Template((ASSETS / 'page.html').read_text(encoding='utf-8')).substitute(
        title=html.escape(title), body=body, toc='\n'.join(toc),
        theme=read_theme(), header=header,
        site_stylesheet=relative_url(Path('assets/site.css'), route),
        stylesheet=relative_url(Path('assets/report.css'), route),
        reports=relative_url(Path('reports/index.html'), route),
        source=html.escape(source_url, quote=True),
    )
    return page, assets, seen, sections


def aws_link(label, target, *, nested=False, current=False):
    return ('<li' + (' class="level-h3"' if nested else '') + '><a href="' + html.escape(target, quote=True) + '"' +
            (' aria-current="page"' if current else '') + '>' + html.escape(label) + '</a></li>')


def aws_navigation(route, *, status, remote=False, others=(), tools=(), comparisons=False):
    """List the AWS section pages; links into the current page stay within the document.

    The first page shows every trend; each kind of copy and each other tool has a page with all of
    its metrics. Remote copies are listed once a run has a remote cell, the copies on other storage
    once a run has a cell there, and a tool once a run has a cell of it: `others` and `tools` are
    (title, page name) of those.
    """
    home, setup = Path('aws-benchmarks/index.html'), Path('aws-benchmarks/setups.html')
    near, far = Path('aws-benchmarks/local.html'), Path('aws-benchmarks/remote.html')
    index = '' if route == home else relative_url(home, route)
    page = lambda label, target: aws_link(
        label, '#report-content' if route == target else relative_url(target, route), current=route == target)
    items = [aws_link('History', index + '#history'), page('Local copies', near)]
    if remote:
        items.append(page('Remote copies', far))
    items += [page(title, Path('aws-benchmarks') / name) for title, name in (*others, *tools)]
    items.append(aws_link('Runs', index + '#runs'))
    if comparisons:
        items.append(page('Comparisons', Path('aws-benchmarks/comparisons.html')))
    if status:
        items.append(aws_link('Collection status', index + '#collection-status'))
    return items + [page('Test setup', setup)]


def aws_page(route, title, body, navigation, footer=''):
    """Wrap generated AWS content in the shared site shell with section navigation."""
    return Template((ASSETS / 'aws-page.html').read_text(encoding='utf-8')).substitute(
        title=html.escape(title), theme=read_theme(), header=site_header(route, has_aws_history=True),
        site_stylesheet=relative_url(Path('assets/site.css'), route),
        stylesheet=relative_url(Path('assets/report.css'), route),
        aws_stylesheet=relative_url(Path('assets/aws.css'), route),
        navigation=''.join(navigation), body=body,
        footer=footer + 'RCP Tools · <a href="' + relative_url(Path('aws-benchmarks/index.html'), route) +
               '">AWS benchmarks</a>')


def aws_benchmark_pages(repository):
    """Read legacy Git history as data, never checked-out code."""
    from infra.aws_benchmark import production_publish
    records, commit = production_publish.history(repository)
    if not records:
        return {}
    return render_aws_benchmarks(records, footer=(
        '<p>Legacy read-only history. History commit: <code>' + html.escape(commit) + '</code></p>'))


def retained_aws_benchmark_pages(directory, reader_revision, inventory_sha256):
    """Consume a bounded, proof-bound directory without consulting Git history."""
    from infra.aws_benchmark import production_reports
    records, index = production_reports.public_batch(directory, reader_revision, inventory_sha256)
    rows, events = [], {}
    for observation in [index['active'], *index['observations']]:
        if 'weekly_event' in observation:
            events[observation['run_key']] = observation['weekly_event']
            # only ready records have a trigger. Keep pending ownership and any failures visible
            if observation['weekly_event'] == 'workflow_dispatch':
                continue
        fields = (observation.get('run_key', '—'), observation['state'],
                  observation.get('phase', '—'), observation.get('reason', '—') +
                  (' ' + ' '.join(production_reports.publication.progress.lines(observation['progress']))
                   if 'progress' in observation else ''),
                  'yes' if observation['retired'] else 'no')
        rows.append('<tr>' + ''.join('<td>' + html.escape(value) + '</td>' for value in fields) + '</tr>')
    processing = 'complete' if index['processing_complete'] else 'incomplete; some records are deferred'
    # the table is folded away only when every observation is a finished, published record
    attention = (not records or index['active']['state'] != 'idle' or
                 any(observation['state'] != 'ready' for observation in index['observations']))
    status = (
        '<section aria-labelledby="collection-status"><h2 id="collection-status">Collection status</h2>'
        '<p>Observed at: <time>' + html.escape(index['observed_at']) + '</time>. '
        'Discovery: complete. Record processing: ' + processing + '.</p>'
        '<details' + (' open' if attention else '') + '><summary>Observations in this snapshot</summary>'
        '<p>The first row is the lease observation at that time; it is not a fresh physical teardown check. '
        'Retirement and cleanup verification belong to individual retained records. '
        'Recorded worker outcomes are provisional until retirement-bound validation. '
        'Pending, held and deferred entries are not successful measurements.</p>'
        '<div class="table-scroll"><table><thead><tr><th>Run</th><th>State</th><th>Phase</th>'
        '<th>Details</th><th>Retirement recorded</th></tr></thead><tbody>' + ''.join(rows) +
        '</tbody></table></div></details></section>')
    empty = '' if records else (
        'Discovery and processing completed; no retained public records were found.'
        if index['processing_complete'] and not index['observations'] and index['active']['state'] == 'idle'
        else 'No public records are available to display in this snapshot. See the observations below.')
    diagnostics = production_reports.public_diagnostics(directory, index, records=records)
    return render_aws_benchmarks(records, diagnostics=diagnostics, retained=True, weekly_events=events,
        status=status, empty=empty, footer=(
        '<p>Reader revision: <code>' + html.escape(reader_revision) + '</code><br>'
        'Snapshot inventory SHA256: <code>' + html.escape(inventory_sha256) + '</code></p>'))


def aws_run_table(rows):
    return ('<div class="table-scroll"><table class="data"><thead><tr><th>Run</th><th>Result</th>'
            '<th>Suite</th><th>Commit</th><th>Took</th><th>Collected</th></tr></thead><tbody>' +
            ''.join(rows) + '</tbody></table></div>')


def render_aws_benchmarks(records, *, diagnostics=None, retained=False, weekly_events=None,
                          status='', empty='', footer=''):
    """Render frozen public JSON and numeric companions; never retained HTML or binaries.

    Record-derived content comes from script-free renderers; the shared shell adds
    only the generator's own static theme script.
    """
    from infra.aws_benchmark import production_comparisons, production_export, production_history
    home, setup = Path('aws-benchmarks/index.html'), Path('aws-benchmarks/setups.html')
    near, far = Path('aws-benchmarks/local.html'), Path('aws-benchmarks/remote.html')
    retention = ('<p>Still-retained records under the 90-day AWS lifecycle; deletion timing can vary. '
                 'This view is not permanent history.</p>' if retained else '')
    pages, rows, manual_rows, observed, normalized, storage = {}, [], [], [], {}, ''
    companions, weekly_events = diagnostics or {}, weekly_events or {}
    if not set(companions) <= set(records):
        raise ValueError('Resource diagnostics have no frozen public record')
    # split before deciding which plots, file sets and observed setups belong on the dashboard.
    # old snapshots have no trigger and cannot establish that a run was scheduled
    manual, scheduled = {}, {}
    for run_key, raw in records.items():
        value = production_export.validate_public(production_export.results.json_value(
            raw, production_export.MAX_PUBLIC_RECORD))
        if value['run_key'] != run_key:
            raise ValueError('AWS record identity differs')
        if run_key in companions:
            production_export.resource_diagnostics.validate(companions[run_key], value)
        if weekly_events.get(run_key) == 'workflow_dispatch':
            manual[run_key] = value
        else:
            normalized[run_key] = value
            if weekly_events.get(run_key) == 'schedule':
                scheduled[run_key] = value
    diagnostics = {key: extra for key, extra in companions.items() if key in normalized}
    # remote copies get their row and their page, and every page its link there, with the first run that has
    # such a cell
    remote = production_history.has_remote(normalized)
    # and so does each of the other tools, with the first run that has a cell of it
    tools = [scenario for scenario in production_history.present(normalized) if scenario in production_history.TOOLS]
    # and so does each kind of copy on other storage, with the first run that has a cell there
    others = [scenario for scenario in production_history.present(normalized)
              if scenario in production_history.OTHERS]
    # how cp and rsync are measured is said with the first run that has a cell of one
    reference = any(cell['scenario'] in production_history.REFERENCE_CELLS
                    for value in normalized.values() for cell in value.get('cells', ()))
    navigation = lambda route: aws_navigation(route, status=status, remote=remote, comparisons=retained, others=[
        production_history.ROWS[other][:2] for other in others], tools=[
        production_history.ROWS[tool][:2] for tool in tools])
    # the file sets that the pages show as the current ones: those of the weekly suite, once a run of it has
    # measured something
    file_sets = production_history.generation(normalized)
    for run_key, raw in sorted(records.items(), key=lambda item: int(item[0].rsplit('-', 1)[1]), reverse=True):
        value = manual[run_key] if run_key in manual else normalized[run_key]
        identity = value['identity']
        report = Path('aws-benchmarks/runs') / (run_key + '.html')
        pages[Path('aws-benchmarks/records') / (run_key + '.json')] = raw.decode('utf-8')
        extra = companions.get(run_key)
        if extra is None:
            extra = production_export.resource_diagnostics.unavailable(value)
        comparison = None
        if run_key in manual:
            comparison = production_comparisons.model(value, scheduled, companions)
        else:
            if extra['setup'] is not None:
                observed.append(dict(run=identity['run'], href='runs/' + run_key + '.html', setup=extra['setup']))
            # the setup page shows the newest run with figures for the current file sets
            storage = storage or production_history.storage_html(
                identity['run'], 'runs/' + run_key + '.html',
                production_export.resource_diagnostics.storage_use(extra, value), file_sets)
        pages[Path('aws-benchmarks/diagnostics') / (run_key + '.json')] = (
            production_export.collection.encoded(extra).decode('utf-8'))
        body = production_export.render(value, diagnostics=extra, comparison=comparison) + (
            '<section aria-labelledby="raw-data"><h2 id="raw-data">Raw data</h2><ul>'
            f'<li><a href="../records/{run_key}.json">Public JSON record</a>: '
            'the frozen record this page is rendered from.</li>'
            f'<li><a href="../diagnostics/{run_key}.json">Resource diagnostics JSON</a>: '
            'per-copy resources, sampled phases and the observed setup.</li>' +
            # where the logs and the complete results of a run can still be found, and until when
            ('' if production_export.evidence_html(value) is None else
             '<li>Worker evidence (not public): ' + production_export.evidence_html(value) + '.</li>') +
            '</ul>' + retention + '</section>')
        name = ('Run ' if comparison is None else 'Comparison ') + identity['run']
        # where the run's time went has a section on its page, and its total a place in the list of runs
        use = production_export.resource_diagnostics.time_use(extra, value)
        pages[report] = aws_page(report, name + ' · AWS benchmarks', body, navigation(report) + [
            aws_link(name, '#report-content', current=True),
            *([aws_link('Compared with main', '#comparison', nested=True)] if comparison is not None else []),
            aws_link('Results', '#results', nested=True),
            *([aws_link('Where the time went', '#time-use', nested=True)] if use else []),
            aws_link('Resource diagnostics', '#resource-diagnostics', nested=True),
            aws_link('Observed setup', '#observed-setup', nested=True), aws_link('Raw data', '#raw-data', nested=True)])
        listing = rows if comparison is None else manual_rows
        listing.append('<tr><td><a href="runs/' + run_key + '.html">' + html.escape(identity['run']) + '</a></td><td>' +
                    # the name of a suite may wrap after each of its parts, and nowhere else
                    production_export.badge(value) + '</td><td class="suite"><code>' +
                    html.escape(identity['suite']).replace('+', '+<wbr>') +
                    '</code></td><td>' + production_history.commit_html(identity, identity['candidate']) +
                    '</td><td>' + ('<a href="runs/' + run_key + '.html#time-use">' +
                                   production_history.span(use['total']) + '</a>' if use else '—') +
                    '</td><td>' + production_export.collected_html(value) + '</td></tr>')
    if retained:
        route = Path('aws-benchmarks/comparisons.html')
        body = ('<h1>Comparisons</h1><p class="lede">Manual runs of <code>matrix-weekly-3</code> use the same '
                'workloads as the weekly run. Open a run to compare its revision with earlier scheduled runs of '
                '<code>main</code>. Manual results stay out of the history plots.</p>' +
                (aws_run_table(manual_rows) if manual_rows else
                 '<p class="empty">No manual comparisons in this snapshot.</p>') + retention)
        if len(body.encode()) > production_export.MAX_PUBLIC_HTML:
            raise ValueError('AWS comparison index exceeds public HTML bound')
        pages[route] = aws_page(route, 'Comparisons · AWS benchmarks', body, navigation(route), footer)
    setup_content = (
        '<h1>Test setup</h1><p class="lede">Every run uses the same machine type and storage layout, the '
        'datasets below and one of two methods, so they are described here once. What an individual run '
        "observed is in that run's appendix and its diagnostics JSON.</p>" +
        production_export.resource_diagnostics.configuration_html(
            observed[::-1], remote=remote, tools=bool(tools), elsewhere=bool(others),
            sized=file_sets is not production_history.GENERATIONS[0], storage=storage, reference=reference,
            volumes=production_history.EBS in others) +
        production_history.reading_html(
            remote, bool(tools), sized=file_sets is not production_history.GENERATIONS[0]))
    if len(setup_content.encode('utf-8')) > production_export.MAX_PUBLIC_HTML:
        raise ValueError('Central AWS setup page exceeds public HTML bound')
    pages[setup] = aws_page(setup, 'Test setup · AWS benchmarks', setup_content, navigation(setup) + [
        aws_link(label, '#' + fragment, nested=True) for fragment, label in (
            ('machine', 'Machine and storage'), ('storage', 'What the storage allows'), ('datasets', 'Datasets'),
            ('method', 'Method'),
            ('observed', 'Observed values'), ('reading', 'Reading the plots'))])
    # the plots used to live here; keep the address working without a script
    pages[Path('aws-benchmarks/history.html')] = (
        '<!doctype html>\n<html lang="en"><head><meta charset="utf-8">'
        '<meta http-equiv="refresh" content="0; url=index.html#history">'
        '<title>AWS benchmarks · RCP Tools</title></head>'
        '<body><p>The history plots are on the <a href="index.html#history">AWS benchmarks</a> page.</p></body></html>\n')
    runs = ('<p>Retired AWS runs with verified resource termination, newest first. Failed and unavailable runs '
            'stay listed and are excluded from the plots. These records are separate from historical Depot '
            'measurements.</p>' + aws_run_table(rows)
            if rows else '<p>This snapshot contains only <a href="comparisons.html">manual comparisons</a>.</p>'
            if manual else '<p>' + html.escape(empty or 'No public records are listed.') + '</p>')
    # the kinds of copy on other storage that the weekly suite measures: one that it has left out keeps its
    # page and its plots, and is not named among what is tracked
    tracked = [other for other in others if production_history.weekly(other)]
    # the first page shows every trend at once, as copy duration; a run covers every kind of copy, so the
    # list of runs is here too
    pages[home] = aws_page(home, 'AWS benchmarks', (
        '<h1>AWS benchmarks</h1><p class="lede">How long rcp takes to copy '
        '<a href="setups.html#datasets">fixed datasets</a> on one AWS machine type, tracked from commit to commit' + (
            ': locally, through its remote path over loopback, between two mounts of a network filesystem and in '
            'memory' if remote and len(tracked) == 2 else
            ': locally, through its remote path over loopback and between two mounts of a network filesystem'
            if remote and tracked == [production_history.NFS] else
            ': locally, and through its remote path over loopback' if remote else '') + (
            ', and how long ' + ', '.join(tools[:-1]) + ' and ' + tools[-1] + ' take on each copy'
            if len(tools) > 1 else ', and how long ' + tools[0] + ' takes on each copy' if tools else '') +
        '.</p>' +
        production_history.overview(normalized, diagnostics) +
        '<section id="runs" aria-labelledby="runs-title"><h2 id="runs-title">Runs</h2>' + runs + '</section>' +
        status), navigation(home), footer)
    elsewhere = 'the list of runs is on the <a href="index.html#runs">AWS benchmarks</a> page.</p>'
    pages[near] = aws_page(near, 'Local copies · AWS benchmarks', (
        '<h1>Local copies</h1><p class="lede">How long rcp takes to copy each dataset on one AWS machine, with the '
        'CPU time and peak memory of the copy. ' + (
            '<a href="remote.html">Remote copies over loopback</a> have their own page; ' + elsewhere if remote
            else elsewhere[0].upper() + elsewhere[1:]) +
        production_history.render(normalized, diagnostics)), navigation(near), footer)
    if remote:
        pages[far] = aws_page(far, 'Remote copies · AWS benchmarks', (
            '<h1>Remote copies</h1><p class="lede">How long rcp takes to copy the same datasets through its remote '
            'path on one AWS machine: a source and a destination rcpd, started over SSH, exchange the data over '
            'loopback. <a href="local.html">Local copies</a> have their own page; ' + elsewhere +
            production_history.render(normalized, diagnostics, production_history.REMOTE)), navigation(far), footer)
    # where each kind of copy on other storage is made and what that storage is, for the first lines of its page
    volume = production_export.resource_diagnostics.CONFIGURED_STORAGE
    where = {production_history.NFS: (
                 'between two mounts of a network filesystem',
                 'The worker serves its two arrays over NFS on loopback, with a delay that makes every request to '
                 'the server cost milliseconds.'),
             production_history.MEMORY: ('between two filesystems in memory', 'No operation there waits for a disk.'),
             production_history.EBS: (
                 'from one EBS volume to another',
                 'The worker has the two volumes beside its arrays. Each is of the general-purpose kind (gp3) with '
                 f'what such a volume has by default: {volume["ebs_iops"]:,} I/O operations a second and '
                 f'{volume["ebs_throughput_mibps"]} MiB/s.')}
    for other in others:
        title, name = production_history.ROWS[other][:2]
        route = Path('aws-benchmarks') / name
        ended = ''
        if other in production_history.OCCASIONAL:
            # no weekly run has had this kind of copy: it is measured when asked for
            last = production_history.last_day(normalized, diagnostics, other)
            ended = ' The weekly run does not measure this: a run that does is made when asked for' + (
                ', and the last is of ' + last + '.' if last else '.')
        elif other not in tracked:
            last = production_history.last_day(normalized, diagnostics, other)
            ended = ' The weekly run no longer measures this' + (
                ': the last run that did is of ' + last + '.' if last else '.')
        pages[route] = aws_page(route, title + ' · AWS benchmarks', (
            '<h1>' + title + '</h1><p class="lede">How long rcp takes to copy a dataset ' + where[other][0] +
            ' on one AWS machine, with the CPU time and peak memory of the copy. ' + where[other][1] + ended +
            ' <a href="setups.html#machine">Test setup</a> says how that storage is made; ' + elsewhere +
            production_history.render(normalized, diagnostics, other)), navigation(route), footer)
    # what each of the other tools does to a copy, for the first line of its page
    does = dict(rcmp='compare what rcp has just copied with its source, by file size',
                rlink='hard-link what rcp has just copied into a new tree',
                rrm='remove what rcp has just copied')
    # the storage on which a cache is dropped before a tool runs, as it is before a copy
    cold = [name for kind, name in ((production_history.NFS, 'NFS mounts'), (production_history.EBS, 'EBS volumes'))
            if kind in others]
    dropped = ('After a copy between ' + ' or '.join(cold) + ' the cache is dropped first: there the tool starts on a '
               'tree that is not in memory. ' if cold else '')
    for tool in tools:
        title, name = production_history.ROWS[tool][:2]
        route = Path('aws-benchmarks') / name
        pages[route] = aws_page(route, title + ' · AWS benchmarks', (
            '<h1>' + title + '</h1><p class="lede">How long ' + tool + ' takes to ' + does[tool] + ' on one AWS '
            'machine, with its CPU time and peak memory. It runs after a copy, on what that copy left in memory; '
            'a point holds its runs after the local copies of a file set and, when the run has them, after the '
            'remote ones. ' + dropped + elsewhere[0].upper() + elsewhere[1:] +
            production_history.render(normalized, diagnostics, tool)), navigation(route), footer)
    return pages


def refresh_aws_output(directory):
    """Refresh only generated AWS pages in a job-owned output without concurrent writers.

    Observed symlinks and special files are rejected before deletion. These pathname
    checks do not provide a general atomic filesystem snapshot against hostile races.
    """
    if not directory.exists() and not directory.is_symlink():
        return
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise ValueError('Generated AWS output must be a real directory')
    pending = [directory]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                mode = entry.stat(follow_symlinks=False).st_mode
                if stat.S_ISDIR(mode):
                    pending.append(Path(entry.path))
                elif not stat.S_ISREG(mode):
                    raise ValueError('Generated AWS output contains a symlink or special file')
    shutil.rmtree(directory)


def build(root, output, *, has_dashboard=False, aws_history=None, aws_records=None,
          aws_reader_revision=None, aws_inventory_sha256=None):
    """Build the public project pages while preserving history under ci-benchmarks/."""
    proof = (aws_records, aws_reader_revision, aws_inventory_sha256)
    if any(value is not None for value in proof) and not all(value is not None for value in proof):
        raise ValueError('--aws-records, --aws-reader-revision and --aws-inventory-sha256 are required together')
    if aws_history is not None and aws_records is not None:
        raise ValueError('Choose retained AWS records or legacy AWS history, not both')
    if aws_records is not None:
        source, destination = Path(aws_records).resolve(), output.resolve()
        if source.is_relative_to(destination) or destination.is_relative_to(source):
            raise ValueError('Retained AWS input and generated output directories must not overlap')
    root = root.resolve()
    sources = sorted((root / 'docs/reports').glob('*.md'))
    if root / 'docs/reports/README.md' not in sources:
        raise ValueError('Missing reports index: docs/reports/README.md')
    routes = {source: Path('reports/index.html') if source.name == 'README.md'
              else Path('reports') / source.stem / 'index.html' for source in sources}
    dashboard = output / 'ci-benchmarks/index.html'
    if has_dashboard and not dashboard.is_file():
        raise ValueError(f'Missing benchmark dashboard: {dashboard}')
    pages = (retained_aws_benchmark_pages(aws_records, aws_reader_revision, aws_inventory_sha256)
             if aws_records is not None else aws_benchmark_pages(aws_history) if aws_history is not None else {})
    has_aws_history = bool(pages)
    assets, headings, sections = {}, {}, {}
    for source, route in routes.items():
        page, referenced, headings[source], sections[route] = render(source, root, route, routes, has_aws_history=has_aws_history)
        pages[route] = page
        assets.update(referenced)
    pages[Path('index.html')] = landing_page(root, routes, has_dashboard, has_aws_history)
    sections[Path('index.html')] = RepositoryLinks(pages[Path('index.html')], root).sections
    for page, references in sections.items():
        for target, fragment, value in references:
            if target not in headings:
                tokens = MarkdownIt('commonmark').parse(target.read_text(encoding='utf-8'))
                headings[target] = {slug for _, _, slug in heading_ids(tokens)}
            if fragment not in headings[target]:
                kind = 'report' if target in routes else 'repository'
                raise ValueError(f'Missing {kind} section in {page}: {value}')
    for name in ('site.css', 'report.css', 'aws.css', 'landing.css', 'landing.js'):
        assets[Path('assets') / name] = ASSETS / name
    assets[Path('assets/logo.svg')] = root / 'assets/logo.svg'
    if has_dashboard:
        for name in ('history.json', 'changes.json', 'changes.md'):
            assets[Path(name)] = output / 'ci-benchmarks' / name
        if not (output / 'ci-benchmarks/changes.html').is_file():
            raise ValueError('Missing benchmark dashboard: ci-benchmarks/changes.html')
        pages[Path('changes.html')] = f'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>CI benchmark changes · RCP Tools</title>
{read_theme()}
{redirect_script('ci-benchmarks/changes.html')}
<noscript><meta http-equiv="refresh" content="0;url=ci-benchmarks/changes.html"></noscript>
</head><body><a href="ci-benchmarks/changes.html">Continue to CI benchmark changes</a></body></html>
'''
    for destination, source in assets.items():
        if not source.is_file():
            raise ValueError(f'Missing report asset: {source}')
    if aws_records is not None:
        refresh_aws_output(output / 'aws-benchmarks')
    for route, text in pages.items():
        target = output / route
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
    for destination, source in assets.items():
        target = output / destination
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
    return len(pages)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument('--output', type=Path, default=Path('target/report-site'))
    parser.add_argument('--with-benchmark-history', action='store_true',
                        help='require an existing dashboard under the output directory\'s ci-benchmarks/')
    parser.add_argument('--aws-history', type=Path,
                        help='legacy read-only bare Git repository with the fixed aws-benchmark-history ref')
    parser.add_argument('--aws-records', type=Path, help='proof-bound directory of retained AWS public records')
    parser.add_argument('--aws-reader-revision', help='exact trusted reader revision for --aws-records')
    parser.add_argument('--aws-inventory-sha256', help='trusted predecessor inventory digest for --aws-records')
    args = parser.parse_args()
    try:
        count = build(args.root, args.output, has_dashboard=args.with_benchmark_history, aws_history=args.aws_history,
                      aws_records=args.aws_records, aws_reader_revision=args.aws_reader_revision,
                      aws_inventory_sha256=args.aws_inventory_sha256)
    except (OSError, ValueError) as error:
        parser.exit(1, f'report site: {error}\n')
    print(f'Wrote {count} project pages to {args.output}')


if __name__ == '__main__':
    main()
