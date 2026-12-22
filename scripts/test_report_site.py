"""Behavior checks for publishing maintained reports beside benchmark history."""

from html.parser import HTMLParser
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from urllib.parse import unquote, urlsplit


class Elements(HTMLParser):
    def __init__(self, text):
        super().__init__()
        self.tags = []
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        self.tags.append((tag, dict(attrs)))


class ReportSiteTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.repo = self.root / 'repo'
        self.output = self.root / 'project-site'
        self.docs = self.repo / 'docs/reports'
        self.docs.mkdir(parents=True)
        (self.repo / 'README.md').write_text(
            '# Usage\n\n## Examples\n\n## Documentation\n\n## Installation\n\n'
            '## Copy semantics\n\n## Permissions and ownership (`rchm`)\n')
        (self.repo / 'assets').mkdir()
        (self.repo / 'assets/logo.svg').write_text('<svg xmlns="http://www.w3.org/2000/svg"/>')
        (self.docs / 'figures').mkdir()
        (self.docs / 'figures/copy.svg').write_text('<svg xmlns="http://www.w3.org/2000/svg"><title>Copy times</title></svg>')
        (self.docs / 'README.md').write_text('# Reports\n\n[Performance](performance.md)\n')
        (self.docs / 'performance-results.md').write_text('# Complete results\n')
        (self.docs / 'performance.md').write_text(
            '# Copy performance\n\n## Local copies\n\n'
            '[Usage](../../README.md#usage)\n\n![Copy times](figures/copy.svg)\n\n'
            '| Tool | Seconds |\n| --- | ---: |\n| rcp | 300 |\n\n'
            '## Local copies\n\n[Reports](README.md)\n'
            '## Workloads\n\n'
            '| File size | Regular files | Total file bytes |\n| --- | --- | --- |\n'
            '| 1 MB | 1,024,000 | 1.024 TB |\n\n'
            '#### Local Lustre summary\n\n'
            '| File size | Recipe | Wall time (s) |\n| --- | --- | --- |\n'
            '| 1 MB | rcp auto | 519.931 |\n| 1 MB | dcp · 32 ranks | 5,966.359 |\n\n'
            '#### Local Weka summary\n\n'
            '| File size | Recipe | Wall time (s) |\n| --- | --- | --- |\n'
            '| 1 MB | rcp auto | 364.740 |\n| 1 MB | dcp · 32 ranks | 3,848.908 |\n\n'
            '## 5 Linux source tree\n\n'
            '| Scope | Recipe | Wall time (s) |\n| --- | --- | --- |\n'
            '| Local | rcp auto | 2.484 |\n| Local | cp | 2.497 |\n')

    def build(self, *flags, env=None):
        return subprocess.run(
            [sys.executable, '-B', str(Path(__file__).with_name('report_site.py')),
             '--root', str(self.repo), '--output', str(self.output), *flags],
            text=True, capture_output=True, env=env,
        )

    def aws_record(self, run='123', *, passed=True):
        from infra.aws_benchmark import production_export as public
        value = dict(schema=public.SCHEMA, run_key='repo-655073755-run-' + run,
            retirement_sha256='1' * 64, benchmark_valid=passed, cleanup_verified=True,
            validation=public.VALIDATION, series_contract=public.results.SERIES_CONTRACT,
            identity=dict(run=run + '-1', run_url=f'https://github.com/wykurz/rcp/actions/runs/{run}/attempts/1',
                suite='bulk-1g-metadata', baseline='a' * 40, candidate='a' * 40, controller='b' * 40),
            comparison='A/A qualification', measurements=[], note='Two local pairs do not establish broad variance.')
        if passed:
            value.update(timestamp='2026-10-22T19:00:00Z', verification={'policy': 'metadata-size'},
                measurements=[dict(case_id='bulk', variant_id='rcp-default', series_id='aws-local-ext4-v1',
                    median=620.5, samples=[620, 621])])
        return value

    def aws_history(self, records):
        repository = self.root / 'aws-history.git'
        environment = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1',
            GIT_AUTHOR_NAME='Offline test', GIT_AUTHOR_EMAIL='test@example.invalid',
            GIT_COMMITTER_NAME='Offline test', GIT_COMMITTER_EMAIL='test@example.invalid')
        def git(*args, source=None):
            result = subprocess.run(['git', '--git-dir=' + str(repository), *args], input=source,
                text=True, capture_output=True, env=environment, check=True)
            return result.stdout.strip()
        git('init', '--bare')
        if records is None:
            return repository
        entries = []
        for name, (mode, value) in records.items():
            raw = value if isinstance(value, str) else json.dumps(value)
            blob = git('hash-object', '-w', '--stdin', source=raw)
            entries.append(f'{mode} blob {blob}\t{name}\n')
        tree = git('mktree', source=''.join(entries))
        outer = git('mktree', source=f'040000 tree {tree}\trecords\n')
        commit = git('commit-tree', outer, '-m', 'Offline public history')
        git('update-ref', 'refs/heads/aws-benchmark-history', commit)
        return repository

    def retained_batch(self, records=(), **updates):
        from infra.aws_benchmark.production_publish import inventory
        directory = Path(tempfile.mkdtemp(prefix='retained-', dir=self.root))
        entries = []
        for value in records:
            raw = json.dumps(value, separators=(',', ':')).encode()
            (directory / (value['run_key'] + '.json')).write_bytes(raw)
            entries.append(dict(run_key=value['run_key'], sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw)))
        index = dict(schema='rcp-production-retained-reports-v1', repository_id='655073755',
            reader_revision='c' * 40, observed_at='2026-11-07T12:00:00+00:00', retention_days=90,
            discovery_complete=True, processing_complete=True, active=dict(state='idle', retired=False),
            observations=[dict(state='ready', retired=True, run_key=item['run_key']) for item in entries], records=entries)
        index.update(updates)
        (directory / 'index.json').write_text(json.dumps(index))
        return directory, index['reader_revision'], inventory(directory)

    def build_retained(self, batch, *flags, **kwargs):
        directory, revision, digest = batch
        return self.build('--aws-records', str(directory), '--aws-reader-revision', revision,
                          '--aws-inventory-sha256', digest, *flags, **kwargs)

    def assert_site_links_resolve(self):
        for page in self.output.rglob('*.html'):
            for tag, attrs in Elements(page.read_text()).tags:
                value = attrs.get('href') if tag in {'a', 'link'} else attrs.get('src')
                if not value:
                    continue
                url = urlsplit(value)
                if url.scheme or url.netloc:
                    continue
                self.assertFalse(url.path.startswith('/'), value)
                target = (page.parent / unquote(url.path)).resolve() if url.path else page
                if target.is_dir():
                    target /= 'index.html'
                self.assertTrue(target.is_file(), (page, value))
                if url.fragment and target.suffix == '.html':
                    self.assertIn(unquote(url.fragment), [a.get('id') for _, a in Elements(target.read_text()).tags])

    def diagnostic_batch(self, *, two=False):
        from infra.aws_benchmark import production_diagnostics as diagnostics
        from infra.aws_benchmark.test_production_diagnostics import inputs
        from infra.aws_benchmark.production_publish import inventory
        _, raw, worker = inputs()
        values = [self.aws_record()]
        values[0]['measurements'] = [
            dict(case_id='bulk-1g-1tb', variant_id=variant, series_id='s-' + variant,
                median=sum(samples) / len(samples), samples=samples)
            for variant, samples in [('rcp-default', [621.653719, 621.398035]),
                                     ('rcp-baseline', [621.099793, 621.336719])]]
        if two:
            second = json.loads(json.dumps(values[0]))
            second['run_key'] = 'repo-655073755-run-124'
            second['identity'].update(run='124-1', run_url='https://github.com/wykurz/rcp/actions/runs/124/attempts/1')
            values.append(second)
        directory, revision, _ = self.retained_batch(values)
        index = json.loads((directory / 'index.json').read_text())
        index.update(schema='rcp-production-retained-reports-v2', diagnostics=[])
        for value in values:
            extra = diagnostics.derive(value, b'archive', raw, worker)
            body = json.dumps(extra, separators=(',', ':')).encode()
            (directory / (value['run_key'] + '.diagnostics.json')).write_bytes(body)
            index['diagnostics'].append(dict(run_key=value['run_key'],
                sha256=hashlib.sha256(body).hexdigest(), bytes=len(body)))
        (directory / 'index.json').write_text(json.dumps(index))
        return (directory, revision, inventory(directory)), values

    def test_retained_resources_backfill_preserves_frozen_json_and_appends_the_observed_setup(self):
        batch, values = self.diagnostic_batch()
        value = values[0]
        source = batch[0] / (value['run_key'] + '.json')
        original = source.read_bytes()
        result = self.build_retained(batch)
        self.assertEqual(result.returncode, 0, result.stderr)
        copied = self.output / 'aws-benchmarks/records' / (value['run_key'] + '.json')
        self.assertEqual(copied.read_bytes(), original)
        self.assertEqual(source.read_bytes(), original)
        page = (self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')).read_text()
        self.assertIn('Peak RSS KiB', page)
        self.assertIn('93,644', page)
        self.assertIn('System CPU s', page)
        self.assertIn('canonical qualification record', page)
        self.assertIn("<details><summary>Hardware, storage and software recorded by this run</summary>", page)
        self.assertIn('8275CL', page)
        self.assertIn('href="../records/' + value['run_key'] + '.json"', page)
        self.assertIn('href="../diagnostics/' + value['run_key'] + '.json"', page)
        self.assertNotIn('setups.html#setup-', page)
        self.assertNotIn('PRIVATE', page)
        setup = (self.output / 'aws-benchmarks/setups.html').read_text()
        self.assertIn('Intel(R) Xeon(R) Platinum', setup)
        self.assertIn('Observed host RAM</th><td>not recorded', setup)
        self.assertIn('10,240,000', setup)
        self.assertIn('exactly 100 times less', setup)
        self.assertIn("id='reading'", setup)
        self.assertIn('not confidence intervals', setup)
        self.assert_site_links_resolve()

    def test_landing_page_leads_with_duration_tiles_and_preserves_frozen_records(self):
        batch, values = self.diagnostic_batch(two=True)
        result = self.build_retained(batch)
        self.assertEqual(result.returncode, 0, result.stderr)
        index = (self.output / 'aws-benchmarks/index.html').read_text()
        # one tile per file set, and a plot for the one that has runs; duration only
        self.assertEqual(index.count("data-overview='local'"), 4)
        self.assertEqual(index.count('<svg '), 1)
        self.assertNotIn('data-history-metric', index)
        self.assertNotIn('Peak memory', index)
        self.assertLess(index.index('data-overview'), index.index('id="runs"'))
        self.assertLess(index.index('id="runs"'), index.index('id="collection-status"'))
        self.assertIn('over worker-reported run start', index)
        # the page goes from its one-line purpose straight to the plots: no disclaimer box
        self.assertNotIn('class="note"', index)
        lede = index.index('class="lede"')
        self.assertEqual(index[lede:index.index('data-overview')].count('<p'), 0)
        # every metric and the data tables are on the page of local copies
        local = (self.output / 'aws-benchmarks/local.html').read_text()
        self.assertIn('<h1>Local copies</h1>', local)
        for metric in ('duration', 'cpu', 'memory'):
            self.assertEqual(local.count("data-history-metric='" + metric + "'"), 1)
        self.assertEqual(local.count('<svg '), 3)
        self.assertIn('Peak memory', local)
        self.assertIn('<summary>Data table</summary>', local)
        self.assertIn('No qualified runs yet for 100 MB files, 1 MB files and 1 KB files.', local)
        self.assertNotIn('id="runs"', local)
        self.assertNotIn('class="note"', local)
        self.assertNotIn('PRIVATE', local)
        self.assertNotIn('PRIVATE', index)
        self.assertEqual(index.count('<script'), 1)
        for value in values:
            name = value['run_key'] + '.json'
            self.assertEqual((self.output / 'aws-benchmarks/records' / name).read_bytes(),
                             (batch[0] / name).read_bytes())
        self.assert_site_links_resolve()

    def test_old_history_address_redirects_to_the_landing_page_without_scripts(self):
        result = self.build_retained(self.retained_batch([self.aws_record()]))
        self.assertEqual(result.returncode, 0, result.stderr)
        stub = (self.output / 'aws-benchmarks/history.html').read_text()
        self.assertIn('<meta http-equiv="refresh" content="0; url=index.html#history">', stub)
        self.assertIn('<a href="index.html#history">', stub)
        self.assertNotIn('<script', stub)
        self.assertNotIn('<svg', stub)
        self.assert_site_links_resolve()

    def test_matching_observed_setups_are_described_once_and_kept_as_run_appendices(self):
        batch, values = self.diagnostic_batch(two=True)
        result = self.build_retained(batch)
        self.assertEqual(result.returncode, 0, result.stderr)
        setup = (self.output / 'aws-benchmarks/setups.html').read_text()
        self.assertEqual(setup.count('Intel(R) Xeon(R) Platinum 8275CL'), 1)
        self.assertIn('merged across the 2 runs', setup)
        self.assertNotIn("id='setup-", setup)
        for value in values:
            page = (self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')).read_text()
            self.assertIn("id='observed-setup'", page)
            self.assertEqual(page.count('8275CL'), 1)

    def test_aws_pages_share_the_site_shell_and_section_navigation(self):
        value = self.aws_record()
        result = self.build_retained(self.retained_batch([value]))
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = {'aws-benchmarks/index.html': ('#history', 'local.html', '#runs', '#collection-status',
                                                  'setups.html'),
                    'aws-benchmarks/local.html': ('index.html#history', '#report-content', 'index.html#runs',
                                                  'index.html#collection-status', 'setups.html'),
                    'aws-benchmarks/setups.html': ('index.html#history', 'local.html', 'index.html#runs', '#observed',
                                                   '#reading'),
                    'aws-benchmarks/runs/' + value['run_key'] + '.html':
                        ('../index.html#history', '../local.html', '../index.html#runs', '../setups.html', '#results',
                         '#raw-data')}
        for relative, links in expected.items():
            with self.subTest(page=relative):
                page = (self.output / relative).read_text()
                elements = Elements(page)
                self.assertEqual([attrs.get('class') for tag, attrs in elements.tags if tag == 'header'], ['site-header'])
                styles = [attrs['href'] for tag, attrs in elements.tags
                          if tag == 'link' and attrs.get('rel') == 'stylesheet']
                self.assertEqual([Path(style).name for style in styles], ['site.css', 'report.css', 'aws.css'])
                navigation = page[page.index('<nav aria-label="AWS benchmark pages">'):]
                navigation = navigation[:navigation.index('</nav>')]
                hrefs = [attrs.get('href') for tag, attrs in Elements(navigation).tags if tag == 'a']
                for link in links:
                    self.assertIn(link, hrefs)
                # the only script is the generator's own static theme script
                self.assertEqual(page.count('<script'), 1)
                self.assertIn('<script id="site-theme">', page)
                self.assertIn('class="theme-toggle"', page)
        self.assertTrue((self.output / 'assets/aws.css').is_file())
        detail = (self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')).read_text()
        self.assertIn('<title>Run 123-1 · AWS benchmarks · RCP Tools</title>', detail)
        self.assert_site_links_resolve()

    def test_a_page_with_side_navigation_is_as_wide_as_its_header_and_benchmark_pages_are_centred(self):
        import re
        assets = Path(__file__).with_name('report-site')
        report, aws = ((assets / name).read_text() for name in ('report.css', 'aws.css'))
        rule = lambda style, selector: style[style.index(selector + ' {'):].split('}', 1)[0]
        # one width for the header and for the navigation with the content under it, so that the logo stands
        # above the navigation; the landing page loads neither stylesheet and keeps its narrower header
        self.assertIn('--page-width: 1444px', rule(report, ':root'))
        self.assertIn('width: min(var(--page-width), calc(100% - 2 * var(--site-gutter)))', rule(report, '.site-header'))
        layout = rule(report, '.page-layout')
        self.assertIn('max-width: calc(var(--page-width) + 2 * var(--site-gutter))', layout)
        self.assertIn('grid-template-columns: var(--navigation-width) minmax(0, 1fr)', layout)
        self.assertIn('gap: var(--navigation-gap)', layout)
        self.assertNotIn('report.css', (assets / 'landing.html').read_text())
        # a benchmark page leaves on the right what the navigation takes on the left: its content is centred
        self.assertIn('max-width: calc(var(--page-width) - 2 * (var(--navigation-width) + var(--navigation-gap)))',
                      rule(aws, '.page-layout > main'))
        # only the benchmark pages do: a report keeps the whole width for its tables and figures
        self.assertNotIn('main {', re.sub(r'^main \{ min-width: 0; \}$', '', report, flags=re.M))
        result = self.build_retained(self.retained_batch([self.aws_record()]))
        self.assertEqual(result.returncode, 0, result.stderr)
        styles = lambda page: [Path(attrs['href']).name for tag, attrs in Elements((self.output / page).read_text()).tags
                               if tag == 'link' and attrs.get('rel') == 'stylesheet']
        self.assertEqual(styles('aws-benchmarks/index.html'), ['site.css', 'report.css', 'aws.css'])
        self.assertEqual(styles('reports/index.html'), ['site.css', 'report.css'])
        self.assertEqual(styles('index.html'), ['site.css', 'landing.css'])

    def test_central_setup_page_obeys_the_public_html_bound(self):
        from unittest.mock import patch
        import report_site
        from infra.aws_benchmark import production_export
        with patch.object(production_export, 'MAX_PUBLIC_HTML', 100):
            with self.assertRaisesRegex(ValueError, 'Central AWS setup'):
                report_site.render_aws_benchmarks({})

    def test_the_setup_page_shows_what_the_arrays_did_in_the_newest_run_that_recorded_it(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        from infra.aws_benchmark.test_storage_limit import TYPICAL, command, sampled
        def setup(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})[Path('aws-benchmarks/setups.html')]
        slow = [command(600.0, 468.0, 300.0, 483.0, 105.0, .5)]
        older = sampled('matrix-1g-local', copies={index: slow for index in range(3)})
        newer = sampled('matrix-1g-local+remote', run='43200000002', at='2026-11-27T08:30:00+00:00')
        unsampled = matrix_example('matrix-1g-local', run='43200000003', at='2026-11-28T08:30:00+00:00')
        page = setup([older, newer, unsampled])
        # the newest run recorded nothing, so the one before it is shown; an older run's figures are not mixed in
        self.assertIn("during the copies of run <a href='runs/repo-655073755-run-43200000002.html'>43200000002-1</a>",
                      page)
        self.assertIn('<td>1 GB files</td><td>Remote copy over loopback</td><td>1.56 GB/s</td><td>98%</td>', page)
        self.assertNotIn('0.78 GB/s', page)
        self.assertEqual(page.count('<th>Written to the destination</th>'), 1)
        # the section is reached from the navigation and from the note on copy duration
        self.assertIn('<li class="level-h3"><a href="#storage">What the storage allows</a></li>', page)
        self.assertIn("For the terabyte file sets it cannot be shorter than the destination array allows: see "
                      "<a href='#storage'>What the storage allows</a>", page)
        self.assertIn('0.78 GB/s', setup([older]))
        # without any recorded figures the description stands alone
        page = setup([unsampled])
        self.assertIn("<h2 id='storage'>What the storage allows</h2>", page)
        self.assertNotIn('<th>Written to the destination</th>', page)
        for phrase in ('remote', 'rcpd'):
            self.assertNotIn(phrase, page.lower())

    def test_reinventoried_diagnostic_identity_tampering_fails_before_site_writes(self):
        from infra.aws_benchmark.production_publish import inventory
        batch, values = self.diagnostic_batch()
        directory, revision, _ = batch
        path = directory / (values[0]['run_key'] + '.diagnostics.json')
        value = json.loads(path.read_text())
        value['retirement_sha256'] = '9' * 64
        raw = json.dumps(value).encode()
        path.write_bytes(raw)
        index = json.loads((directory / 'index.json').read_text())
        index['diagnostics'][0].update(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
        (directory / 'index.json').write_text(json.dumps(index))
        result = self.build_retained((directory, revision, inventory(directory)))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.output / 'aws-benchmarks/index.html').exists())

    def test_retained_directory_cli_uses_no_git_and_preserves_frozen_json_and_links(self):
        value = self.aws_record()
        value.update(schema='rcp-production-public-report-v3', qualification_outcome='passed',
                     collected_at='2026-11-06T18:00:00+00:00', timestamp='1999-01-01T00:00:00Z')
        batch = self.retained_batch([value])
        result = self.build_retained(batch, env=dict(os.environ, PATH=''))
        self.assertEqual(result.returncode, 0, result.stderr)
        index = (self.output / 'aws-benchmarks/index.html').read_text()
        self.assertNotIn('Rolling 90-day', index)
        self.assertIn('Reader revision', index)
        self.assertIn(batch[2], index)
        self.assertNotIn('History commit', index)
        self.assertIn('2026-11-06T18:00:00+00:00', index)
        self.assertNotIn('1999-01-01', index)
        self.assertIn('href="aws-benchmarks/index.html">AWS benchmarks', (self.output / 'index.html').read_text())
        copied = self.output / 'aws-benchmarks/records' / (value['run_key'] + '.json')
        self.assertEqual(copied.read_bytes(), (batch[0] / copied.name).read_bytes())
        detail = (self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')).read_text()
        self.assertIn('Collected at', detail)
        self.assertIn(value['collected_at'], detail)
        self.assertNotIn('1999-01-01', detail)
        # how long the raw data is kept is said once, where the raw data is linked
        self.assertIn('Still-retained records under the 90-day AWS lifecycle; deletion timing can vary.', detail)
        self.assertNotIn('90-day AWS lifecycle', index)
        # nothing needs attention, so the observation table stays folded away
        self.assertIn('<details><summary>Observations in this snapshot</summary>', index)
        self.assert_site_links_resolve()

    def test_complete_empty_retained_snapshot_is_visible_and_honest(self):
        result = self.build_retained(self.retained_batch())
        self.assertEqual(result.returncode, 0, result.stderr)
        page = (self.output / 'aws-benchmarks/index.html').read_text()
        self.assertIn('Discovery and processing completed; no retained public records were found.', page)
        self.assertIn('Discovery: complete. Record processing: complete.', page)
        self.assertIn('<td>idle</td>', page)
        self.assertNotIn('History commit', page)
        self.assertIn('AWS benchmarks', (self.output / 'reports/index.html').read_text())
        self.assertIn('No manual', (self.output / 'aws-benchmarks/comparisons.html').read_text())
        self.assert_site_links_resolve()

    def weekly_pair(self):
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        records = [matrix_example('matrix-weekly-3', run=run, at=date + 'T08:30:00+00:00')[0]
                   for run, date in [('445', '2026-12-07'), ('446', '2026-12-08')]]
        for value in records:
            value['identity']['controller'] = value['identity']['candidate']
        return records

    def test_retained_weekly_comparison_of_main_has_its_own_index_but_keeps_its_urls(self):
        weekly, experiment = self.weekly_pair()
        active = dict(state='pending', retired=False, run_key='repo-655073755-run-450', phase='closing')
        observations = [dict(run_key=weekly['run_key'], retired=True, state='ready', weekly_event='schedule'),
                        dict(run_key=experiment['run_key'], retired=True, state='ready',
                             weekly_event='workflow_dispatch'),
                        dict(run_key='repo-655073755-run-447', retired=True, state='held', reason='needs review')]
        batch = self.retained_batch([weekly, experiment], observations=observations, active=active)
        result = self.build_retained(batch)
        self.assertEqual(result.returncode, 0, result.stderr)
        root = self.output / 'aws-benchmarks'
        dashboard = (root / 'index.html').read_text()
        self.assertIn('href="comparisons.html"', dashboard)
        self.assertIn('repo-655073755-run-450', dashboard)
        self.assertIn('needs review', dashboard)
        self.assertIn('445-1', dashboard)
        for page in root.glob('*.html'):
            if page.name != 'comparisons.html':
                with self.subTest(page=page.name):
                    self.assertNotIn(experiment['run_key'], page.read_text())
                    self.assertNotIn('446-1', page.read_text())
        index = (root / 'comparisons.html').read_text()
        route = 'runs/' + experiment['run_key'] + '.html'
        self.assertIn('href="' + route + '"', index)
        self.assertNotIn('445-1', index)
        detail = (root / route).read_text()
        self.assertIn('href="#comparison"', detail)
        self.assertIn('href="../comparisons.html"', detail)
        self.assertIn('445-1', detail)
        self.assertIn('7 Dec 2026', detail)
        self.assertIn('Peak RSS', detail)
        self.assertIn('unavailable', detail)
        self.assertNotIn('This run as one history point', detail)
        self.assertIn('Frozen measurements', detail)
        self.assertLess(detail.index("id='comparison'"), detail.index("id='results'"))
        name = experiment['run_key'] + '.json'
        self.assertEqual((root / 'records' / name).read_bytes(), (batch[0] / name).read_bytes())
        self.assertEqual(detail.count('<script'), 1)
        self.assert_site_links_resolve()

    def test_manual_run_alone_does_not_create_weekly_plots_or_change_the_shared_setup(self):
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        from infra.aws_benchmark.production_publish import inventory
        record, extra = matrix_example('matrix-weekly-3')
        key = record['run_key']
        directory, revision, _ = self.retained_batch([record], observations=[
            dict(run_key=key, retired=True, state='ready', weekly_event='workflow_dispatch')])
        raw = json.dumps(extra).encode()
        (directory / (key + '.diagnostics.json')).write_bytes(raw)
        index = json.loads((directory / 'index.json').read_text())
        index.update(schema='rcp-production-retained-reports-v2', diagnostics=[
            dict(run_key=key, sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))])
        (directory / 'index.json').write_text(json.dumps(index))
        result = self.build_retained((directory, revision, inventory(directory)))
        self.assertEqual(result.returncode, 0, result.stderr)
        root = self.output / 'aws-benchmarks'
        self.assertFalse((root / 'remote.html').exists())
        self.assertFalse((root / 'rrm.html').exists())
        self.assertNotIn('8275CL', (root / 'setups.html').read_text())
        self.assertNotIn(key, (root / 'index.html').read_text())
        self.assertIn('8275CL', (root / 'runs' / (key + '.html')).read_text())
        self.assertIn('No earlier', (root / 'runs' / (key + '.html')).read_text())
        self.assert_site_links_resolve()

    def test_unmarked_weekly_history_is_visible_but_never_used_as_a_scheduled_baseline(self):
        earlier, later = self.weekly_pair()
        observations = [dict(run_key=earlier['run_key'], retired=True, state='ready'),
                        dict(run_key=later['run_key'], retired=True, state='ready', weekly_event='workflow_dispatch')]
        result = self.build_retained(self.retained_batch([earlier, later], observations=observations))
        self.assertEqual(result.returncode, 0, result.stderr)
        root = self.output / 'aws-benchmarks'
        self.assertIn('445-1', (root / 'index.html').read_text())
        detail = (root / 'runs' / (later['run_key'] + '.html')).read_text()
        self.assertIn('No earlier', detail)
        self.assertNotIn('445-1', detail)
        self.assert_site_links_resolve()

    def test_manual_runs_cannot_become_baselines_and_failed_comparisons_keep_their_evidence(self):
        from infra.aws_benchmark.test_matrix_pages import FAILED, matrix_example
        earlier, later = self.weekly_pair()
        failed, _ = matrix_example('matrix-weekly-3', run='447', outcomes={n: FAILED for n in range(14)})
        records = [earlier, later, failed]
        observations = [dict(run_key=run['run_key'], retired=True, state='ready', weekly_event='workflow_dispatch')
                        for run in records]
        result = self.build_retained(self.retained_batch(records, observations=observations))
        self.assertEqual(result.returncode, 0, result.stderr)
        root = self.output / 'aws-benchmarks'
        detail = (root / 'runs' / (later['run_key'] + '.html')).read_text()
        self.assertIn('No earlier', detail)
        self.assertNotIn('445-1', detail)
        self.assertIn('447-1', (root / 'comparisons.html').read_text())
        self.assertNotIn('447-1', (root / 'index.html').read_text())
        failure = (root / 'runs' / (failed['run_key'] + '.html')).read_text()
        self.assertIn('No completed measurements', failure)
        self.assertIn('&lt;b&gt;bold&lt;/b&gt;', failure)
        self.assertNotIn('<b>bold</b>', failure)
        self.assert_site_links_resolve()

    def test_retained_page_surfaces_recorded_progress_without_final_measurements(self):
        from infra.aws_benchmark import production_progress
        value = dict(schema=production_progress.SCHEMA, worker_outcome='succeeded',
            close_category='instance_exited', capacity_deadline='2026-11-13T20:28:48+00:00',
            worker_deadline='2026-11-13T11:24:03+00:00', retirement_not_before='2026-11-13T23:43:48+00:00',
            instance_termination='recorded', cleanup_stage='not_recorded', cleanup_verified_at=None)
        active = dict(state='pending', retired=False, run_key='repo-655073755-run-123',
            phase='closing', reason='ownership remains held until collection and retirement', progress=value)
        result = self.build_retained(self.retained_batch(active=active))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        page = (self.output / 'aws-benchmarks/index.html').read_text()
        self.assertIn('success recorded (provisional', page)
        self.assertIn('Earliest retirement safety time: 2026-11-13T23:43:48+00:00', page)
        self.assertIn('not a fresh EC2 check', page)
        self.assertIn('No public records are available to display', page)

    def test_held_pending_and_deferred_snapshot_is_not_empty_success_and_escapes_data(self):
        active = dict(state='pending', retired=False, run_key='repo-655073755-run-123',
                      phase='<script>phase</script>', reason='Waiting & watching "lease"')
        observations = [dict(state='held', retired=False, run_key='repo-655073755-run-124',
                             reason='<img src=x onerror=alert(1)>'),
                        dict(state='deferred', retired=False, run_key='repo-655073755-run-125',
                             reason='Remaining records need a later snapshot')]
        result = self.build_retained(self.retained_batch(active=active, observations=observations, processing_complete=False))
        self.assertEqual(result.returncode, 0, result.stderr)
        page = (self.output / 'aws-benchmarks/index.html').read_text()
        self.assertIn('No public records are available to display', page)
        self.assertNotIn('no retained public records were found', page)
        self.assertIn('Record processing: incomplete', page)
        self.assertIn('<details open><summary>Observations in this snapshot</summary>', page)
        self.assertIn('not a fresh physical teardown check', page)
        for state in ('pending', 'held', 'deferred'):
            self.assertIn('<td>' + state + '</td>', page)
        self.assertIn('&lt;script&gt;phase&lt;/script&gt;', page)
        self.assertIn('&lt;img src=x onerror=alert(1)&gt;', page)
        self.assertIn('Waiting &amp; watching &quot;lease&quot;', page)
        self.assertNotIn('<script>phase', page)
        self.assertFalse(any('onerror' in attrs for _, attrs in Elements(page).tags))
        self.assert_site_links_resolve()

    def test_retained_directory_requires_all_proofs_and_rejects_legacy_ambiguity(self):
        batch = self.retained_batch()
        choices = [('--aws-records', str(batch[0])), ('--aws-reader-revision', batch[1]),
                   ('--aws-inventory-sha256', batch[2])]
        for omitted in range(3):
            flags = [item for index, pair in enumerate(choices) if index != omitted for item in pair]
            with self.subTest(omitted=omitted):
                result = self.build(*flags)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('required together', result.stderr)
                self.assertFalse(self.output.exists())
        result = self.build_retained(batch, '--aws-history', str(self.root / 'absent.git'))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('not both', result.stderr)
        self.assertFalse(self.output.exists())

    def test_retained_directory_rejects_proof_or_public_record_mismatch_before_output(self):
        from infra.aws_benchmark.production_publish import inventory
        batch = self.retained_batch([self.aws_record()])
        for revision, digest in (('d' * 40, batch[2]), (batch[1], '0' * 64), ('invalid', batch[2]), (batch[1], 'invalid')):
            with self.subTest(revision=revision, digest=digest):
                result = self.build_retained((batch[0], revision, digest))
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.output.exists())
        path = batch[0] / (self.aws_record()['run_key'] + '.json')
        value = json.loads(path.read_text())
        value['private'] = '<script>private retained data</script>'
        path.write_text(json.dumps(value))
        index_path = batch[0] / 'index.json'
        index = json.loads(index_path.read_text())
        index['records'][0].update(bytes=path.stat().st_size, sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        index_path.write_text(json.dumps(index))
        result = self.build_retained((batch[0], batch[1], inventory(batch[0])))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())

    def test_retained_directory_rejects_unavailable_discovery_and_unbounded_observations(self):
        for changes in (dict(discovery_complete=False),
                        dict(active=dict(state='held', retired=False, reason='x' * 513))):
            with self.subTest(changes=changes):
                result = self.build_retained(self.retained_batch(**changes))
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.output.exists())

    def test_retained_directory_rejects_symlinks_extra_html_and_oversized_record(self):
        from infra.aws_benchmark.production_export import MAX_PUBLIC_RECORD
        from infra.aws_benchmark.production_publish import inventory
        batch = self.retained_batch()
        alias = self.root / 'retained-link'
        alias.symlink_to(batch[0], target_is_directory=True)
        result = self.build_retained((alias, batch[1], batch[2]))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())
        extra = batch[0] / 'retained.html'
        extra.write_text('<script>never execute or publish</script>')
        result = self.build_retained((batch[0], batch[1], inventory(batch[0])))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())
        extra.unlink()
        value = self.aws_record()
        batch = self.retained_batch([value])
        path = batch[0] / (value['run_key'] + '.json')
        outside = self.root / 'outside-record.json'
        outside.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(outside)
        result = self.build_retained(batch)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())
        path.unlink()
        path.write_bytes(b' ' * (MAX_PUBLIC_RECORD + 1))
        result = self.build_retained((batch[0], batch[1], inventory(batch[0])))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())

    def test_retained_public_values_are_escaped_and_unavailable_outcomes_keep_their_meaning(self):
        value = self.aws_record('125', passed=False)
        value.update(schema='rcp-production-public-report-v3', qualification_outcome='evidence-unavailable',
                     collected_at='2026-11-06T18:00:00+00:00')
        value['identity']['suite'] = '<script>suite</script>'
        value['comparison'] = '<img src=x onerror=alert(1)>'
        result = self.build_retained(self.retained_batch([value]))
        self.assertEqual(result.returncode, 0, result.stderr)
        for relative in ('aws-benchmarks/index.html', 'aws-benchmarks/runs/' + value['run_key'] + '.html'):
            text = (self.output / relative).read_text()
            self.assertIn('&lt;script&gt;suite&lt;/script&gt;', text)
            self.assertNotIn('<script>suite', text)
            self.assertNotIn('<img src=x', text)
            self.assertIn('unavailable; workload outcome unknown', text)
            self.assertNotIn('failed; excluded from performance history', text)

    def test_retained_refresh_removes_expired_records_but_preserves_depot_and_docs(self):
        self.test_preserves_existing_benchmark_dashboard()
        depot = {p.name: p.read_bytes() for p in (self.output / 'ci-benchmarks').iterdir()}
        value = self.aws_record()
        first = self.build_retained(self.retained_batch([value]), '--with-benchmark-history')
        self.assertEqual(first.returncode, 0, first.stderr)
        old = self.output / 'aws-benchmarks/records' / (value['run_key'] + '.json')
        old_page = self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')
        self.assertTrue(old.exists())
        report = (self.output / 'reports/performance/index.html').read_bytes()
        second = self.build_retained(self.retained_batch(), '--with-benchmark-history')
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertFalse(old.exists())
        self.assertFalse(old_page.exists())
        self.assertEqual({p.name: p.read_bytes() for p in (self.output / 'ci-benchmarks').iterdir()}, depot)
        self.assertEqual((self.output / 'reports/performance/index.html').read_bytes(), report)
        self.assert_site_links_resolve()

    def test_invalid_retained_input_preserves_existing_generated_site(self):
        batch = self.retained_batch([self.aws_record()])
        result = self.build_retained(batch)
        self.assertEqual(result.returncode, 0, result.stderr)
        before = {p.relative_to(self.output): p.read_bytes() for p in self.output.rglob('*') if p.is_file()}
        result = self.build_retained((batch[0], batch[1], '0' * 64))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual({p.relative_to(self.output): p.read_bytes() for p in self.output.rglob('*') if p.is_file()}, before)

    def test_retained_input_and_output_overlap_is_rejected_without_changing_evidence(self):
        batch = self.retained_batch([self.aws_record()])
        before = {p.name: p.read_bytes() for p in batch[0].iterdir()}
        for output in (batch[0], batch[0] / 'site', batch[0].parent):
            with self.subTest(output=output):
                result = self.build_retained(batch, '--output', str(output))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('must not overlap', result.stderr)
                self.assertEqual({p.name: p.read_bytes() for p in batch[0].iterdir()}, before)
        self.assertFalse((batch[0] / 'site').exists())

    def test_retained_refresh_rejects_output_symlinks_and_special_files_without_deleting_targets(self):
        batch = self.retained_batch()
        self.output.mkdir()
        outside = self.root / 'outside'
        outside.mkdir()
        sentinel = outside / 'keep.txt'
        sentinel.write_text('preserve')
        target = self.output / 'aws-benchmarks'
        target.symlink_to(outside, target_is_directory=True)
        result = self.build_retained(batch)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(sentinel.read_text(), 'preserve')
        target.unlink()
        target.mkdir()
        child = target / 'unsafe'
        child.symlink_to(sentinel)
        result = self.build_retained(batch)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(sentinel.read_text(), 'preserve')
        child.unlink()
        if hasattr(os, 'mkfifo'):
            os.mkfifo(child)
            result = self.build_retained(batch)
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(child.exists())
        self.assertFalse((self.output / 'index.html').exists())

    def test_aws_history_navigation_requires_actual_records(self):
        for records in (None, {}):
            with self.subTest(records=records):
                repository = self.aws_history(records)
                result = self.build('--aws-history', str(repository))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn('AWS benchmarks', (self.output / 'index.html').read_text())
                self.assertFalse((self.output / 'aws-benchmarks/index.html').exists())

    def test_supported_legacy_history_over_512_records_keeps_complete_site_inventory(self):
        records = {}
        for index in range(513):
            value = self.aws_record(str(1000 + index))
            value["measurements"][0]["case_id"] = "bulk-1g-1tb"
            records[value["run_key"] + ".json"] = ("100644", json.dumps(value))
        repository = self.aws_history(records)
        result = self.build("--aws-history", str(repository))
        self.assertEqual(result.returncode, 0, result.stderr)
        directory = self.output / "aws-benchmarks/records"
        self.assertEqual(len(list(directory.glob("*.json"))), 513)
        oldest = "repo-655073755-run-1000.json"
        self.assertEqual((directory / oldest).read_text(), records[oldest][1])
        index = (self.output / "aws-benchmarks/index.html").read_text()
        history, runs = index[index.index("id='history'"):index.index('id="runs"')], index[index.index('id="runs"'):]
        self.assertIn("newest 32 qualified runs. Older runs are not plotted", history)
        self.assertIn("runs/repo-655073755-run-1512.html", history)
        self.assertNotIn("runs/repo-655073755-run-1000.html", history)
        self.assertIn("runs/repo-655073755-run-1000.html", runs)
        self.assertEqual(runs.count("<span class='badge badge-passed'>"), 513)
        self.assertTrue((self.output / "aws-benchmarks/runs/repo-655073755-run-1000.html").is_file())

    def test_aws_records_render_separately_with_resolving_links_and_public_json(self):
        passed, failed = self.aws_record(), self.aws_record('124', passed=False)
        records = {value['run_key'] + '.json': ('100644', value) for value in (passed, failed)}
        repository = self.aws_history(records)
        result = self.build('--aws-history', str(repository))
        self.assertEqual(result.returncode, 0, result.stderr)
        landing = (self.output / 'index.html').read_text()
        self.assertIn('href="aws-benchmarks/index.html">AWS benchmarks', landing)
        self.assertNotIn('ci-benchmarks', landing)
        index = (self.output / 'aws-benchmarks/index.html').read_text()
        self.assertIn('failed; excluded from performance history', index)
        self.assertLess(index.index('124-1'), index.index('123-1'))
        for value in (passed, failed):
            record = self.output / 'aws-benchmarks/records' / (value['run_key'] + '.json')
            self.assertEqual(json.loads(record.read_text()), value)
            page = self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')
            self.assertIn('Cleanup', page.read_text())
            self.assertIn('verified', page.read_text())
            body = page.read_text().split('<article class="aws">')[1]
            self.assertNotIn('<script', body)
        for page in self.output.rglob('*.html'):
            for tag, attrs in Elements(page.read_text()).tags:
                value = attrs.get('href') if tag in {'a', 'link'} else attrs.get('src')
                if not value:
                    continue
                url = urlsplit(value)
                if url.scheme or url.netloc:
                    continue
                self.assertFalse(url.path.startswith('/'), value)
                target = (page.parent / unquote(url.path)).resolve() if url.path else page
                if target.is_dir():
                    target /= 'index.html'
                self.assertTrue(target.is_file(), (page, value))
                if url.fragment and target.suffix == '.html':
                    self.assertIn(unquote(url.fragment), [a.get('id') for _, a in Elements(target.read_text()).tags])

    def test_matrix_runs_are_listed_plotted_and_described_as_unverified(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import FAILED, matrix_example
        from infra.aws_benchmark.test_production_history import observed
        runs = [observed('42458459014', '08'), matrix_example('matrix-all-local', outcomes={1: FAILED}),
                matrix_example('matrix-commission-local', run='43200000002', at='2026-11-21T08:30:00+00:00')]
        records = {record['run_key']: production_export.collection.encoded(record) for record, _ in runs}
        pages = report_site.render_aws_benchmarks(records, diagnostics={record['run_key']: extra for record, extra in runs})
        index, local = pages[Path('aws-benchmarks/index.html')], pages[Path('aws-benchmarks/local.html')]
        self.assertIn("<span class='badge badge-partial'>3 of 4 measurements completed</span>", index)
        self.assertIn("<span class='badge badge-passed'>2 of 2 measurements completed</span>", index)
        self.assertIn('<code>matrix-all-local</code>', index)
        for title in ('1 GB files', '1 MB files', '1 KB files'):
            fragment = {'1 GB files': 'bulk-1g-1tb', '1 MB files': 'bulk-1m-1024gb',
                        '1 KB files': 'tiny-1k-10240k'}[title]
            self.assertIn('<h2 id=\'history-' + fragment + '-title\'>' + title + '</h2>', local)
            # its tile on the first page opens that section
            self.assertIn("<a href='local.html#history-" + fragment + "' aria-label='" + title +
                          ", local copies'>" + title + '</a>', index)
        self.assertIn('No qualified runs yet for 100 MB files.', local)
        self.assertIn("<h3 id='overview-local-bulk-100m-1024gb'>100 MB files</h3></figcaption>"
                      "<p class='delta'>No qualified run yet.</p>", index)
        # the small test fixtures of the commissioning run are measured, and not part of any trend
        self.assertIn('2 qualified measurements are outside these trends', local)
        page = pages[Path('aws-benchmarks/runs/repo-655073755-run-43200000001.html')]
        self.assertIn('<li>Worker evidence (not public): <code>production/runs/repo-655073755-run-43200000001/'
                      'collection/</code> in the benchmark bucket until about 18 Feb 2027; fetch it with '
                      '<code>just aws-benchmark-evidence repo-655073755-run-43200000001 DIRECTORY</code>.</li>', page)
        self.assertIn('What happened', page)
        self.assertIn('During copy: copy 1 failed with exit codes [3]: &lt;b&gt;bold&lt;/b&gt;', page)
        self.assertNotIn('<b>bold', page)
        setup = pages[Path('aws-benchmarks/setups.html')]
        self.assertIn('three fresh copies of each file set with one build', setup)
        self.assertIn('differs between runs', setup)
        diagnostics = json.loads(pages[Path('aws-benchmarks/diagnostics/repo-655073755-run-43200000001.json')])
        self.assertEqual(diagnostics['schema'], 'rcp-public-resource-diagnostics-v2')

    def test_remote_copies_get_a_page_of_their_own_once_a_run_has_a_remote_cell(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        local = matrix_example('matrix-1g-local')
        pages = site([local])
        # until a run has a remote cell no page says anything about remote copies
        self.assertNotIn(Path('aws-benchmarks/remote.html'), pages)
        for path, document in pages.items():
            if path.suffix == '.html':
                with self.subTest(page=str(path)):
                    # in any case and any place: an address, a title, a sentence
                    for phrase in ('remote', 'rcpd', 'page of their own'):
                        self.assertNotIn(phrase, document.lower())
        setup = pages[Path('aws-benchmarks/setups.html')]
        self.assertIn('The copy datapath is local on one host, not a network copy', setup)
        self.assertIn('The plots show local copies on one host.', setup)
        self.assertIn('No qualified runs yet for 100 MB files, 1 MB files and 1 KB files.',
                      pages[Path('aws-benchmarks/local.html')])
        self.assertNotIn("id='overview-remote'", pages[Path('aws-benchmarks/index.html')])
        # the first page says what is copied where the datasets are described
        self.assertIn('How long rcp takes to copy <a href="setups.html#datasets">fixed datasets</a> on one AWS '
                      'machine type, tracked from commit to commit.</p>', pages[Path('aws-benchmarks/index.html')])
        both = matrix_example('matrix-1g-local+remote', run='43200000002', at='2026-11-27T08:30:00+00:00')
        pages = site([local, both])
        index, remote = pages[Path('aws-benchmarks/index.html')], pages[Path('aws-benchmarks/remote.html')]
        local = pages[Path('aws-benchmarks/local.html')]
        self.assertIn('<h1>Remote copies</h1>', remote)
        self.assertIn("data-history-metric='source_cpu'", remote)
        self.assertIn('rcpd over loopback, with default settings · 1 run</p>', remote)
        self.assertIn('copied locally by rcp with default settings · 2 runs</p>', local)
        self.assertNotIn("data-history-metric='source_cpu'", local)
        # the first page shows both kinds of copy, the local row first
        self.assertLess(index.index("id='overview-local'"), index.index("id='overview-remote'"))
        self.assertEqual((index.count("data-overview='local'"), index.count("data-overview='remote'")), (4, 4))
        self.assertIn("<a href='remote.html#history-bulk-1g-1tb' aria-label='1 GB files, remote copies'>1 GB files"
                      "</a>", index)
        self.assertIn('tracked from commit to commit: locally, and through its remote path over loopback.</p>', index)
        # each page says where the others are, and every page of the section links to all of them
        self.assertIn("<a href='remote.html'>CPU time and peak memory of each rcpd, and data tables</a>", index)
        self.assertIn('<a href="local.html">Local copies</a>', remote)
        self.assertIn('<a href="remote.html">Remote copies over loopback</a>', local)
        for page in (index, local, pages[Path('aws-benchmarks/setups.html')]):
            self.assertIn('<li><a href="remote.html">Remote copies</a></li>', page)
        for page in (index, remote, pages[Path('aws-benchmarks/setups.html')]):
            self.assertIn('<li><a href="local.html">Local copies</a></li>', page)
        self.assertIn('<li><a href="#report-content" aria-current="page">Remote copies</a></li>', remote)
        self.assertIn('<li><a href="#report-content" aria-current="page">Local copies</a></li>', local)
        self.assertIn('<li><a href="index.html#history">History</a></li>', remote)
        page = pages[Path('aws-benchmarks/runs/repo-655073755-run-43200000002.html')]
        self.assertIn('<li><a href="../remote.html">Remote copies</a></li>', page)
        self.assertIn('<li><a href="../local.html">Local copies</a></li>', page)
        self.assertIn('<td>Remote copy over loopback</td><td>measured</td>', page)
        self.assertIn('<td>source rcpd</td><td>complete</td>', page)
        # run links on the remote page resolve from where that page is
        self.assertIn("href='runs/repo-655073755-run-43200000002.html'", remote)
        self.assertEqual(json.loads(pages[Path('aws-benchmarks/diagnostics/repo-655073755-run-43200000002.json')])
                         ['schema'], 'rcp-public-resource-diagnostics-v3')
        setup = pages[Path('aws-benchmarks/setups.html')]
        self.assertIn('<strong>Remote copies.</strong>', setup)
        self.assertIn('exchange the data over loopback TCP', setup)
        self.assertIn('three fresh copies of each file set under each scenario', setup)
        self.assertIn('<a href="local.html">local copies</a> and <a href="remote.html">remote copies</a>', setup)
        self.assertNotIn('The copy datapath is local on one host', setup)
        # a file set measured remotely only is not said to have no runs at all
        self.assertIn('No qualified local runs yet for 100 MB files, 1 MB files and 1 KB files.', local)

    def test_a_site_with_remote_cells_has_no_dangling_link(self):
        from infra.aws_benchmark.production_publish import inventory
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        runs = [matrix_example('matrix-all-local'),
                matrix_example('matrix-all-local+remote', run='43200000002', at='2026-11-27T08:30:00+00:00')]
        directory, revision, _ = self.retained_batch([record for record, _ in runs])
        index = json.loads((directory / 'index.json').read_text())
        index.update(schema='rcp-production-retained-reports-v2', diagnostics=[])
        for record, extra in runs:
            body = json.dumps(extra, separators=(',', ':')).encode()
            (directory / (record['run_key'] + '.diagnostics.json')).write_bytes(body)
            index['diagnostics'].append(dict(run_key=record['run_key'], sha256=hashlib.sha256(body).hexdigest(),
                                             bytes=len(body)))
        (directory / 'index.json').write_text(json.dumps(index))
        result = self.build_retained((directory, revision, inventory(directory)))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.output / 'aws-benchmarks/remote.html').is_file())
        self.assert_site_links_resolve()

    def test_the_pages_say_what_cp_and_rsync_took_once_a_run_has_copied_with_them(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        # the weekly suite of the time, which measured in memory as well
        weekly = matrix_example('matrix-weekly-2', at='2026-12-07T08:30:00+00:00')
        # until a run has a cell of one, no page says anything of them
        for path, document in site([weekly]).items():
            if path.suffix == '.html':
                with self.subTest(page=str(path)):
                    for phrase in ('rsync', "class='reference'", "id='reference'"):
                        self.assertNotIn(phrase, document)
        reference = matrix_example('matrix-reference-1', run='43400000001', at='2026-12-10T10:00:00+00:00')
        pages = site([weekly, reference])
        root = Path('aws-benchmarks')
        self.assertIn("<li id='reference'><strong>cp and rsync.</strong>", pages[root / 'setups.html'])
        # a part under each file set that they copied, on the page of its kind of copy
        for name, count in (('local.html', 3), ('remote.html', 3), ('nfs.html', 1)):
            self.assertEqual(pages[root / name].count("<div class='reference'>"), count, name)
            # which leads to how the tools were run
            self.assertIn("<a href='setups.html#reference'>How these were measured</a>", pages[root / name])
        self.assertIn('was measured once, for reference: see the page of each kind of copy', pages[root / 'index.html'])
        run = pages[root / 'runs' / (reference[0]['run_key'] + '.html')]
        self.assertIn("<h3 id='reference'>cp and rsync beside rcp</h3>", run)
        self.assertIn('<td>Local copy by rsync</td>', run)
        for name in ('memory.html', 'rcmp.html', 'rlink.html', 'rrm.html'):
            self.assertNotIn("class='reference'", pages[root / name], name)
        # the copies by rcp of that run are points like any other: both runs are in every trend they share
        self.assertIn(' · 2 runs</p>', pages[root / 'local.html'])

    def test_a_kind_of_copy_that_the_weekly_suite_left_out_keeps_its_page_and_says_until_when(self):
        import report_site
        from unittest import mock
        from infra.aws_benchmark import common, production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        before = matrix_example('matrix-weekly-2', at='2026-12-01T08:30:00+00:00')
        after = matrix_example('matrix-weekly-3', run='43300000101', at='2026-12-07T08:30:00+00:00')
        root = Path('aws-benchmarks')
        pages = site([before, after])
        index, memory, mounts = (pages[root / name] for name in ('index.html', 'memory.html', 'nfs.html'))
        # the first page names the kinds of copy that the weekly run tracks
        self.assertIn('tracked from commit to commit: locally, through its remote path over loopback and between two '
                      'mounts of a network filesystem, and how long', index)
        self.assertNotIn('and in memory', index)
        # the page of the copies in memory is kept, and says where its plots end
        self.assertIn('No operation there waits for a disk. The weekly run no longer measures this: the last run that '
                      'did is of 1 Dec 2026. <a href="setups.html#machine">Test setup</a>', memory)
        self.assertIn(' · 1 run</p>', memory)
        self.assertNotIn('no longer measures', mounts)
        self.assertIn(' · 2 runs</p>', mounts)
        # while the weekly suite measured there, both read as they did
        with mock.patch.object(common, 'MATRIX_WEEKLY', 'matrix-weekly-2'):
            pages = site([before, after])
        self.assertIn('between two mounts of a network filesystem and in memory, and how long', pages[root / 'index.html'])
        self.assertNotIn('no longer measures', pages[root / 'memory.html'])

    def test_each_other_tool_gets_a_page_of_its_own_once_a_run_times_it(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        copies = matrix_example('matrix-all-local+remote')
        pages = site([copies])
        tools = ('rcmp', 'rlink', 'rrm')
        # until a run has a cell of one, no page says anything about the other tools
        for path, document in pages.items():
            if path.suffix == '.html':
                with self.subTest(page=str(path)):
                    for phrase in (*tools, 'other tools', 'overview-tools'):
                        self.assertNotIn(phrase, document.lower())
        for tool in tools:
            self.assertNotIn(Path('aws-benchmarks') / (tool + '.html'), pages)
        timed = matrix_example('matrix-all-local+tools+remote+tools', run='43200000002',
                               at='2026-11-27T08:30:00+00:00')
        pages = site([copies, timed])
        index, setup = pages[Path('aws-benchmarks/index.html')], pages[Path('aws-benchmarks/setups.html')]
        remove = pages[Path('aws-benchmarks/rrm.html')]
        self.assertIn('<h1>Remove with rrm</h1>', remove)
        self.assertIn('removed by rrm after each copy · 1 run</p>', remove)
        # a point of that run holds the tool's runs after both kinds of copy
        self.assertIn(' · 6 tool runs', remove)
        self.assertIn("data-history-metric='cpu'", remove)
        self.assertEqual(remove.count("<svg "), 12)
        self.assertEqual(pages[Path('aws-benchmarks/rcmp.html')].count("<svg "), 6)
        self.assertIn('<h1>Hard-link with rlink</h1>', pages[Path('aws-benchmarks/rlink.html')])
        # on the arrays no cache is dropped before a tool runs, and the page says so and no more
        self.assertIn('It runs after a copy, on what that copy left in memory; a point holds its runs after the local '
                      'copies of a file set and, when the run has them, after the remote ones. The list of runs', remove)
        # the first page keeps its two rows of copies and gains one for the tools
        self.assertEqual((index.count("data-overview='local'"), index.count("data-overview='remote'")), (4, 4))
        self.assertEqual([index.count("data-overview='" + tool + "'") for tool in tools], [1, 1, 1])
        self.assertIn("<a href='rrm.html#history-tiny-1k-10240k' aria-label='Remove with rrm, 1 KB files'>", index)
        self.assertIn('locally, and through its remote path over loopback, and how long rcmp, rlink and rrm take on '
                      'each copy.</p>', index)
        # every page of the section links to each tool's page, in the order the tools run
        links = ('<li><a href="rcmp.html">Compare with rcmp</a></li><li><a href="rlink.html">Hard-link with rlink'
                 '</a></li><li><a href="rrm.html">Remove with rrm</a></li>')
        for page in (index, setup, pages[Path('aws-benchmarks/local.html')], pages[Path('aws-benchmarks/remote.html')]):
            self.assertIn(links, page)
        # after the pages of the copies and before the list of runs
        self.assertIn('<li><a href="remote.html">Remote copies</a></li>' + links +
                      '<li><a href="index.html#runs">Runs</a></li>', setup)
        self.assertIn('<li><a href="#report-content" aria-current="page">Remove with rrm</a></li>', remove)
        self.assertIn('<li><a href="rcmp.html">Compare with rcmp</a></li>', remove)
        page = pages[Path('aws-benchmarks/runs/repo-655073755-run-43200000002.html')]
        self.assertIn('<li><a href="../rrm.html">Remove with rrm</a></li>', page)
        self.assertIn('<td>1 KB files</td><td>Remove with rrm, after a local copy</td><td>measured</td>', page)
        self.assertIn('<td>1 KB files</td><td>Remove with rrm, after a remote copy</td><td>measured</td>', page)
        self.assertIn('<h3>1 KB files · Remove with rrm</h3>', page)
        self.assertIn("href='runs/repo-655073755-run-43200000002.html'", remove)
        self.assertEqual(json.loads(pages[Path('aws-benchmarks/diagnostics/repo-655073755-run-43200000002.json')])
                         ['schema'], 'rcp-public-resource-diagnostics-v4')
        self.assertIn('<strong>Other tools.</strong> A matrix run can also time the other tools', setup)
        self.assertIn('<strong>Other tools.</strong> A run can also time <code>rcmp</code>', setup)
        # the pages of the copies are what they were, apart from the links to the new pages
        before = site([copies])[Path('aws-benchmarks/local.html')]
        after = site([copies, timed])[Path('aws-benchmarks/local.html')]
        self.assertEqual(before.count("<svg "), after.count("<svg "))
        self.assertNotIn('outside these trends', after)

    def test_a_site_with_tool_cells_has_no_dangling_link(self):
        from infra.aws_benchmark.production_publish import inventory
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        runs = [matrix_example('matrix-all-local+remote'),
                matrix_example('matrix-all-local+tools+remote+tools', run='43200000002',
                               at='2026-11-27T08:30:00+00:00')]
        directory, revision, _ = self.retained_batch([record for record, _ in runs])
        index = json.loads((directory / 'index.json').read_text())
        index.update(schema='rcp-production-retained-reports-v2', diagnostics=[])
        for record, extra in runs:
            body = json.dumps(extra, separators=(',', ':')).encode()
            (directory / (record['run_key'] + '.diagnostics.json')).write_bytes(body)
            index['diagnostics'].append(dict(run_key=record['run_key'], sha256=hashlib.sha256(body).hexdigest(),
                                             bytes=len(body)))
        (directory / 'index.json').write_text(json.dumps(index))
        result = self.build_retained((directory, revision, inventory(directory)))
        self.assertEqual(result.returncode, 0, result.stderr)
        for tool in ('rcmp', 'rlink', 'rrm'):
            self.assertTrue((self.output / 'aws-benchmarks' / (tool + '.html')).is_file())
        self.assert_site_links_resolve()

    def test_copies_on_other_storage_get_pages_of_their_own_once_a_run_measures_there(self):
        import report_site
        from unittest import mock
        from infra.aws_benchmark import common, production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        arrays = matrix_example('matrix-all-local+tools+remote+tools')
        pages = site([arrays])
        # until a run has a cell there, no page says anything about other storage
        for name in ('nfs.html', 'memory.html'):
            self.assertNotIn(Path('aws-benchmarks') / name, pages)
        for path, document in pages.items():
            if path.suffix == '.html':
                with self.subTest(page=str(path)):
                    for phrase in ('nfs', 'network filesystem', 'filesystems in memory', 'memory.html',
                                   'overview-storage', 'other storage'):
                        self.assertNotIn(phrase, document.lower())
        everywhere = matrix_example('matrix-all-local+tools+remote+tools+nfs+tools+memory+tools', run='43200000002',
                                    at='2026-11-27T08:30:00+00:00')
        # as the pages were while the weekly suite measured in memory as well
        with mock.patch.object(common, 'MATRIX_WEEKLY', 'matrix-weekly-2'):
            pages = site([arrays, everywhere])
        index, setup = pages[Path('aws-benchmarks/index.html')], pages[Path('aws-benchmarks/setups.html')]
        mounts, memory = pages[Path('aws-benchmarks/nfs.html')], pages[Path('aws-benchmarks/memory.html')]
        self.assertIn('<h1>Copies between NFS mounts</h1><p class="lede">How long rcp takes to copy a dataset between '
                      'two mounts of a network filesystem on one AWS machine, with the CPU time and peak memory of the '
                      'copy. The worker serves its two arrays over NFS on loopback, with a delay that makes every '
                      'request to the server cost milliseconds. <a href="setups.html#machine">Test setup</a> says how '
                      'that storage is made; the list of runs is on the', mounts)
        self.assertIn('where a request to the server costs 5 ms · 1 run</p>', mounts)
        self.assertIn('<h1>Copies in memory</h1><p class="lede">How long rcp takes to copy a dataset between two '
                      'filesystems in memory on one AWS machine, with the CPU time and peak memory of the copy. No '
                      'operation there waits for a disk.', memory)
        self.assertIn('between two filesystems in memory · 1 run</p>', memory)
        # one process, as a local copy: duration, CPU time and peak memory of one file set
        self.assertEqual((mounts.count('<svg '), memory.count('<svg ')), (3, 3))
        self.assertNotIn("data-history-metric='source_cpu'", mounts)
        # the first page gains one row for the two, after the rows of the arrays and before the tools
        self.assertEqual([index.count("data-overview='" + kind + "'") for kind in ('local', 'remote', 'nfs', 'memory')],
                         [4, 4, 1, 1])
        self.assertLess(index.index("id='overview-remote'"), index.index("id='overview-storage'"))
        self.assertLess(index.index("id='overview-storage'"), index.index("id='overview-tools'"))
        self.assertIn("<h2 id='overview-storage-title'>Copies on other storage</h2>", index)
        self.assertIn("<a href='nfs.html#history-tiny-1k-700x1024' aria-label='1 KB files on NFS, nfs copies'>", index)
        self.assertIn('locally, through its remote path over loopback, between two mounts of a network filesystem '
                      'and in memory, and how long rcmp, rlink and rrm take on each copy.</p>', index)
        # every page of the section links to both, after the pages of the other copies
        links = ('<li><a href="nfs.html">Copies between NFS mounts</a></li>'
                 '<li><a href="memory.html">Copies in memory</a></li>')
        for page in (index, setup, pages[Path('aws-benchmarks/local.html')], pages[Path('aws-benchmarks/rrm.html')]):
            self.assertIn('<li><a href="remote.html">Remote copies</a></li>' + links +
                          '<li><a href="rcmp.html">Compare with rcmp</a></li>', page)
        self.assertIn('<li><a href="#report-content" aria-current="page">Copies between NFS mounts</a></li>', mounts)
        # a tool does not find in memory what a copy between the mounts left: its page says where that is so
        for name in ('rcmp.html', 'rlink.html', 'rrm.html'):
            self.assertIn('after the remote ones. After a copy between NFS mounts the cache is dropped first: there the '
                          'tool starts on a tree that is not in memory. The list of runs',
                          pages[Path('aws-benchmarks') / name])
        page = pages[Path('aws-benchmarks/runs/repo-655073755-run-43200000002.html')]
        self.assertIn('<li><a href="../nfs.html">Copies between NFS mounts</a></li>', page)
        self.assertIn('<td>1 KB files on NFS</td><td>Copy between NFS mounts</td><td>measured</td>', page)
        self.assertEqual(json.loads(pages[Path('aws-benchmarks/diagnostics/repo-655073755-run-43200000002.json')])
                         ['schema'], 'rcp-public-resource-diagnostics-v5')
        self.assertIn('<strong>Network filesystem.</strong>', setup)
        self.assertIn('<tr><td>1 KB on NFS</td><td>716,800</td>', setup)
        # a tool's page gains the file sets of other storage, and the pages of the arrays are what they were
        remove = pages[Path('aws-benchmarks/rrm.html')]
        self.assertIn("<h2 id='history-tiny-1k-700x1024-title'>1 KB files on NFS</h2>", remove)
        self.assertEqual(remove.count('<svg '), 18)
        before, after = site([arrays])[Path('aws-benchmarks/local.html')], pages[Path('aws-benchmarks/local.html')]
        self.assertEqual(before.count('<svg '), after.count('<svg '))
        self.assertNotIn('outside these trends', after)

    def test_a_run_on_other_storage_without_diagnostics_does_not_stop_the_site(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        record, _ = matrix_example('matrix-all-local+tools+remote+tools+nfs+tools+memory+tools')
        # a run whose archive could not be read has no companion: its pages are written all the same
        pages = report_site.render_aws_benchmarks({record['run_key']: production_export.collection.encoded(record)})
        page = pages[Path('aws-benchmarks/runs/' + record['run_key'] + '.html')]
        self.assertIn('Process-resource availability: unavailable.', page)
        self.assertIn('The mounts of the network filesystem were not recorded for this run.', page)
        fallback = json.loads(pages[Path('aws-benchmarks/diagnostics/' + record['run_key'] + '.json')])
        self.assertEqual((fallback['schema'], fallback['status']), ('rcp-public-resource-diagnostics-v5', 'unavailable'))
        self.assertEqual(fallback['other_storage'], dict(nfs=dict(status='not_recorded'),
                                                         memory=dict(status='not_recorded')))
        # the duration of every cell is still plotted: only CPU time and memory need the companion
        self.assertIn('<h1>Copies between NFS mounts</h1>', pages[Path('aws-benchmarks/nfs.html')])

    def test_a_run_of_every_suite_on_other_storage_has_its_pages_with_and_without_diagnostics(self):
        import report_site
        from infra.aws_benchmark import common, production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        suites = [suite for suite in common.MATRIX_SUITES if 'nfs' in suite or 'memory' in suite]
        self.assertEqual(len(suites), 6)
        for suite in suites:
            record, extra = matrix_example(suite)
            for diagnostics in ({record['run_key']: extra}, None):
                with self.subTest(suite=suite, companion=diagnostics is not None):
                    pages = report_site.render_aws_benchmarks(
                        {record['run_key']: production_export.collection.encoded(record)}, diagnostics=diagnostics)
                    # a page for each kind of copy the suite has, and none for one it has not
                    for kind in ('nfs', 'memory'):
                        self.assertEqual(Path('aws-benchmarks') / (kind + '.html') in pages, kind in suite)
                    self.assertIn(Path('aws-benchmarks/runs') / (record['run_key'] + '.html'), pages)

    def test_the_site_follows_the_file_sets_of_the_weekly_suite_once_it_has_run(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        before = matrix_example('matrix-all-local+tools+remote+tools+nfs+tools+memory+tools')
        weekly = matrix_example('matrix-weekly-2', run='43200000002', at='2026-12-07T08:30:00+00:00')
        earlier, pages = site([before]), site([before, weekly])
        local, index = pages[Path('aws-benchmarks/local.html')], pages[Path('aws-benchmarks/index.html')]
        # until the weekly suite has run nothing says that file sets were replaced
        for document in earlier.values():
            self.assertNotIn('Earlier file sets', document)
        self.assertIn('<td>1,000</td><td>1,000,000,000</td><td>1 TB</td>', earlier[Path('aws-benchmarks/setups.html')])
        # then its file sets are the ones every page shows first, and the first page shows no others
        self.assertIn("<a href='local.html#history-bulk-1g-200gb' aria-label='1 GB files, local copies'>", index)
        self.assertNotIn('bulk-1g-1tb', index.split('<section id="runs"')[0])
        self.assertLess(local.index("id='history-bulk-1g-200gb'"), local.index("<details class='earlier'>"))
        self.assertLess(local.index("<details class='earlier'>"), local.index("id='history-bulk-1g-1tb'"))
        self.assertIn('200 files of 1 GB each (200 GB), copied locally by rcp with default settings · 1 run</p>', local)
        setup = pages[Path('aws-benchmarks/setups.html')]
        self.assertIn('<tr><td>1 GB</td><td>200</td><td>1,000,000,000</td><td>200 GB</td></tr>', setup)
        self.assertIn('takes a minute or two on this machine', setup)
        self.assertIn('For the sets of 1 GB and 1 MB files it cannot be shorter', setup)
        self.assertIn('For the terabyte file sets it cannot be shorter', earlier[Path('aws-benchmarks/setups.html')])
        # the tools are plotted where the weekly suite times them, and their earlier trends are kept
        compare = pages[Path('aws-benchmarks/rcmp.html')]
        self.assertIn("id='history-tiny-1k-2048k'", compare.split("<details class='earlier'>")[0])
        self.assertIn("id='history-bulk-1m-1024gb'", compare.split("<details class='earlier'>")[1])
        self.assertIn('rcmp is timed on the sets of 1 KB files.', compare)
        # the run pages name each file set by the size of its files, whichever generation it is of
        for run in ('43200000001', '43200000002'):
            page = pages[Path('aws-benchmarks/runs/repo-655073755-run-' + run + '.html')]
            self.assertIn('<td>1 GB files</td><td>Local copy</td><td>measured</td>', page)
            self.assertIn('<h3>1 KB files · Remove with rrm</h3>', page)

    def test_a_later_run_of_an_earlier_suite_does_not_take_the_setup_page_back(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_storage_limit import sampled
        # the schedule is switched after the weekly suite has run by hand, so a scheduled run of the suite
        # before it may be the newest run for a while. Every copy of these runs has figures of its arrays
        runs = [sampled('matrix-all-local+tools+remote+tools+nfs+tools+memory+tools'),
                sampled('matrix-weekly-2', run='43200000002', at='2026-12-07T08:30:00+00:00'),
                sampled('matrix-all-local+remote', run='43200000003', at='2026-12-14T08:17:00+00:00')]
        pages = report_site.render_aws_benchmarks(
            {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
            diagnostics={record['run_key']: extra for record, extra in runs})
        setup = pages[Path('aws-benchmarks/setups.html')]
        # the page describes the file sets of the weekly suite, and tabulates what the arrays did during
        # the newest run on those: not during a newer run on the file sets before them
        self.assertIn('<tr><td>1 GB</td><td>200</td><td>1,000,000,000</td><td>200 GB</td></tr>', setup)
        self.assertIn("of run <a href='runs/repo-655073755-run-43200000002.html'>43200000002-1</a>, the newest that "
                      'recorded it.', setup)
        self.assertNotIn("of run <a href='runs/repo-655073755-run-43200000003.html'>", setup)
        # that run is listed, has its page, and is on the earlier trends
        index, local = pages[Path('aws-benchmarks/index.html')], pages[Path('aws-benchmarks/local.html')]
        self.assertIn('<a href="runs/repo-655073755-run-43200000003.html">43200000003-1</a>', index)
        current, earlier = local.split("<details class='earlier'>")
        self.assertIn('200 files of 1 GB each (200 GB), copied locally by rcp with default settings · 1 run</p>', current)
        self.assertIn('1,000 files of 1 GB each (1 TB), copied locally by rcp with default settings · 2 runs</p>', earlier)

    def test_a_run_page_says_where_its_time_went_and_the_list_of_runs_how_long_each_run_took(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        from infra.aws_benchmark.test_time_use import RUN_LEVEL, marked, phase
        # three copies of ten minutes, and ten and a half minutes around them
        runs = [marked('matrix-1g-local', RUN_LEVEL, lambda trial: [phase('command', 600.0)]),
                matrix_example('matrix-1g-local', run='43200000002', at='2026-11-27T08:30:00+00:00')]
        pages = report_site.render_aws_benchmarks(
            {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
            diagnostics={record['run_key']: extra for record, extra in runs})
        timed, plain = (pages[Path('aws-benchmarks/runs/repo-655073755-run-4320000000' + run + '.html')]
                        for run in '12')
        # the section is reached from the navigation of its page, where it stands on the page
        links = ('<li class="level-h3"><a href="#results">Results</a></li>'
                 '<li class="level-h3"><a href="#time-use">Where the time went</a></li>'
                 '<li class="level-h3"><a href="#resource-diagnostics">Resource diagnostics</a></li>')
        self.assertIn(links, timed)
        self.assertIn("<h2 id='time-use'>Where the time went</h2>", timed)
        # a run that marked no phase has no section, and no link to one
        self.assertNotIn('time-use', plain)
        self.assertIn(links.replace('<li class="level-h3"><a href="#time-use">Where the time went</a></li>', ''), plain)
        index = pages[Path('aws-benchmarks/index.html')]
        self.assertIn('<th>Commit</th><th>Took</th><th>Collected</th>', index)
        self.assertIn('</code></a></td><td><a href="runs/repo-655073755-run-43200000001.html#time-use">40 min 31 s</a>'
                      '</td><td><time ', index)
        self.assertIn('</code></a></td><td>—</td><td><time ', index)

    def test_the_list_of_runs_breaks_the_name_of_a_suite_between_its_parts_only(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        record, extra = matrix_example('matrix-1g-local+tools+remote')
        index = report_site.render_aws_benchmarks(
            {record['run_key']: production_export.collection.encoded(record)},
            diagnostics={record['run_key']: extra})[Path('aws-benchmarks/index.html')]
        # the longest suite has eight parts: its cell may wrap after each, and the stylesheet lets it wrap nowhere
        # else, so that neither the name nor the commit beside it is cut in the middle
        self.assertIn('<td class="suite"><code>matrix-1g-local+<wbr>tools+<wbr>remote</code></td>', index)
        self.assertNotIn('<td><code>matrix-', index)

    def test_a_site_with_two_generations_of_file_sets_has_no_dangling_link(self):
        from infra.aws_benchmark.production_publish import inventory
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        runs = [matrix_example('matrix-all-local+tools+remote+tools+nfs+tools+memory+tools'),
                matrix_example('matrix-weekly-2', run='43200000002', at='2026-12-07T08:30:00+00:00')]
        directory, revision, _ = self.retained_batch([record for record, _ in runs])
        index = json.loads((directory / 'index.json').read_text())
        index.update(schema='rcp-production-retained-reports-v2', diagnostics=[])
        for record, extra in runs:
            body = json.dumps(extra, separators=(',', ':')).encode()
            (directory / (record['run_key'] + '.diagnostics.json')).write_bytes(body)
            index['diagnostics'].append(dict(run_key=record['run_key'], sha256=hashlib.sha256(body).hexdigest(),
                                             bytes=len(body)))
        (directory / 'index.json').write_text(json.dumps(index))
        result = self.build_retained((directory, revision, inventory(directory)))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_site_links_resolve()

    def test_a_site_with_cells_on_other_storage_has_no_dangling_link(self):
        from infra.aws_benchmark.production_publish import inventory
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        runs = [matrix_example('matrix-all-local+tools+remote+tools'),
                matrix_example('matrix-all-local+tools+remote+tools+nfs+tools+memory+tools', run='43200000002',
                               at='2026-11-27T08:30:00+00:00'),
                matrix_example('matrix-ebs-1', run='43500000001', at='2027-01-12T10:00:00+00:00')]
        directory, revision, _ = self.retained_batch([record for record, _ in runs])
        index = json.loads((directory / 'index.json').read_text())
        index.update(schema='rcp-production-retained-reports-v2', diagnostics=[])
        for record, extra in runs:
            body = json.dumps(extra, separators=(',', ':')).encode()
            (directory / (record['run_key'] + '.diagnostics.json')).write_bytes(body)
            index['diagnostics'].append(dict(run_key=record['run_key'], sha256=hashlib.sha256(body).hexdigest(),
                                             bytes=len(body)))
        (directory / 'index.json').write_text(json.dumps(index))
        result = self.build_retained((directory, revision, inventory(directory)))
        self.assertEqual(result.returncode, 0, result.stderr)
        for name in ('nfs.html', 'memory.html', 'ebs.html', 'rrm.html'):
            self.assertTrue((self.output / 'aws-benchmarks' / name).is_file())
        self.assert_site_links_resolve()

    def test_copies_between_ebs_volumes_get_a_page_once_a_run_measures_on_their_file_set(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        def site(runs):
            return report_site.render_aws_benchmarks(
                {record['run_key']: production_export.collection.encoded(record) for record, _ in runs},
                diagnostics={record['run_key']: extra for record, extra in runs})
        weekly = matrix_example('matrix-weekly-3', at='2026-12-07T08:30:00+00:00')
        commission = matrix_example('matrix-commission-ebs', run='43450000001', at='2026-12-16T10:00:00+00:00')
        root = Path('aws-benchmarks')
        # neither a weekly run nor a commissioning run on the volumes opens a page of them: no weekly run
        # would follow to fill it
        for runs in ([weekly], [weekly, commission]):
            pages = site(runs)
            self.assertNotIn(root / 'ebs.html', pages)
            for path, document in pages.items():
                if path.suffix == '.html' and path.parent.name != 'runs':
                    with self.subTest(page=str(path), runs=len(runs)):
                        for phrase in ('ebs.html', 'EBS volumes', '1 KB on EBS', '1 KB files on EBS'):
                            self.assertNotIn(phrase, document)
        page = pages[root / 'runs' / (commission[0]['run_key'] + '.html')]
        self.assertIn('<td>Copy between EBS volumes</td><td>measured</td>', page)
        self.assertNotIn('ebs.html', page)
        measured = matrix_example('matrix-ebs-1', run='43500000001', at='2027-01-12T10:00:00+00:00')
        pages = site([weekly, commission, measured])
        index, setup, volumes = (pages[root / name] for name in ('index.html', 'setups.html', 'ebs.html'))
        self.assertIn('<h1>Copies between EBS volumes</h1><p class="lede">How long rcp takes to copy a dataset from one '
                      'EBS volume to another on one AWS machine, with the CPU time and peak memory of the copy. The '
                      'worker has the two volumes beside its arrays. Each is of the general-purpose kind (gp3) with '
                      'what such a volume has by default: 3,000 I/O operations a second and 125 MiB/s. The weekly run '
                      'does not measure this: a run that does is made when asked for, and the last is of 12 Jan 2027. '
                      '<a href="setups.html#machine">Test setup</a> says how that storage is made; the list of runs is '
                      'on the', volumes)
        self.assertIn('from one EBS volume to another, each of the general-purpose kind (gp3) with 3,000 IOPS and '
                      '125 MiB/s · 1 run</p>', volumes)
        # one process, as a local copy: duration, CPU time and peak memory of one file set
        self.assertEqual(volumes.count('<svg '), 3)
        # the first page still names what the weekly run tracks, and has the tile of the volumes
        self.assertIn('tracked from commit to commit: locally, through its remote path over loopback and between two '
                      'mounts of a network filesystem, and how long', index)
        self.assertIn('<span>between two NFS mounts, and last on 12 Jan 2027 between two EBS volumes</span>', index)
        self.assertIn("<a href='ebs.html#history-tiny-1k-700x1024-ebs' aria-label='1 KB files on EBS, ebs copies'>",
                      index)
        # every page of the section links to it, after the other copies and before the tools
        for page in (index, setup, pages[root / 'local.html'], pages[root / 'rrm.html']):
            self.assertIn('<li><a href="nfs.html">Copies between NFS mounts</a></li>'
                          '<li><a href="ebs.html">Copies between EBS volumes</a></li>'
                          '<li><a href="rcmp.html">Compare with rcmp</a></li>', page)
        self.assertIn('<li><a href="#report-content" aria-current="page">Copies between EBS volumes</a></li>', volumes)
        page = pages[root / 'runs' / (measured[0]['run_key'] + '.html')]
        self.assertIn('<li><a href="../ebs.html">Copies between EBS volumes</a></li>', page)
        self.assertIn('<td>1 KB files on EBS</td><td>Copy between EBS volumes by cp</td><td>measured</td>', page)
        self.assertEqual(json.loads(pages[root / 'diagnostics' / (measured[0]['run_key'] + '.json')])['schema'],
                         'rcp-public-resource-diagnostics-v8')
        self.assertIn('<strong>EBS volumes.</strong>', setup)
        self.assertIn('<tr><td>1 KB on EBS</td><td>716,800</td>', setup)
        self.assertIn("<h2 id='history-tiny-1k-700x1024-ebs-title'>1 KB files on EBS</h2>", pages[root / 'rrm.html'])
        self.assertIn('After a copy between NFS mounts or EBS volumes the cache is dropped first: there the tool starts '
                      'on a tree that is not in memory. The list of runs', pages[root / 'rrm.html'])
        # the pages of the copies that the weekly run measures plot what they did
        before = site([weekly])
        for name in ('local.html', 'remote.html', 'nfs.html'):
            self.assertEqual(before[root / name].count('<svg '), pages[root / name].count('<svg '))
            self.assertNotIn('outside these trends', pages[root / name])
        # a run that only tried opens the page, which then has no day to name
        from infra.aws_benchmark import common
        from infra.aws_benchmark.test_reference_pages import FAILED
        nothing = {number: FAILED for number in range(len(common.MATRIX_SUITES['matrix-ebs-1']))}
        tried = matrix_example('matrix-ebs-1', run='43500000001', at='2027-01-12T10:00:00+00:00', outcomes=nothing)
        volumes = site([weekly, tried])[root / 'ebs.html']
        self.assertIn('The weekly run does not measure this: a run that does is made when asked for. <a href=', volumes)
        self.assertIn('No qualified ebs runs yet for 1 KB files on EBS.', volumes)

    def test_a_run_of_each_suite_on_ebs_volumes_has_its_pages_with_and_without_diagnostics(self):
        import report_site
        from infra.aws_benchmark import common, production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        self.assertEqual(sorted(common.MATRIX_EBS_SUITES), ['matrix-commission-ebs', 'matrix-ebs-1'])
        for suite in common.MATRIX_EBS_SUITES:
            record, extra = matrix_example(suite)
            for diagnostics in ({record['run_key']: extra}, None):
                with self.subTest(suite=suite, companion=diagnostics is not None):
                    pages = report_site.render_aws_benchmarks(
                        {record['run_key']: production_export.collection.encoded(record)}, diagnostics=diagnostics)
                    # the page of the copies comes with a run on their file set, not with one on a fixture
                    self.assertEqual(Path('aws-benchmarks/ebs.html') in pages, suite == 'matrix-ebs-1')
                    page = pages[Path('aws-benchmarks/runs') / (record['run_key'] + '.html')]
                    document = json.loads(pages[Path('aws-benchmarks/diagnostics') / (record['run_key'] + '.json')])
                    self.assertEqual(document['schema'], 'rcp-public-resource-diagnostics-v8')
                    if diagnostics is None:
                        # a run whose archive could not be read has no companion: its pages are written all the same
                        self.assertIn('Process-resource availability: unavailable.', page)
                        self.assertIn('The EBS volumes were not recorded for this run.', page)
                        self.assertEqual((document['status'], document['other_storage']),
                                         ('unavailable', dict(ebs=dict(status='not_recorded'))))

    def test_a_remote_cell_that_was_never_measured_still_opens_the_remote_page(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import matrix_example
        from infra.aws_benchmark.test_remote_pages import UNREACHABLE
        record, extra = matrix_example('matrix-1g-local+remote', outcomes={1: UNREACHABLE})
        pages = report_site.render_aws_benchmarks({record['run_key']: production_export.collection.encoded(record)},
                                                  diagnostics={record['run_key']: extra})
        remote = pages[Path('aws-benchmarks/remote.html')]
        self.assertIn('No qualified remote runs yet for 1 GB files, 100 MB files, 1 MB files and 1 KB files.', remote)
        self.assertNotIn('<figure', remote)

    def test_no_page_carries_a_disclaimer_about_the_honesty_of_its_own_numbers(self):
        import report_site
        from infra.aws_benchmark import production_export
        from infra.aws_benchmark.test_matrix_pages import FAILED, matrix_example
        from infra.aws_benchmark.test_production_history import observed
        runs = [observed('42458459014', '08'), matrix_example('matrix-all-local', outcomes={1: FAILED}),
                matrix_example('matrix-1g-local+remote', run='43200000002', at='2026-11-27T08:30:00+00:00')]
        records = {record['run_key']: production_export.collection.encoded(record) for record, _ in runs}
        for retained in (False, True):
            pages = report_site.render_aws_benchmarks(records, retained=retained, diagnostics={
                record['run_key']: extra for record, extra in runs})
            documents = {path: text for path, text in pages.items() if path.suffix == '.html'}
            self.assertGreaterEqual(len(documents), 7)
            self.assertIn(Path('aws-benchmarks/remote.html'), documents)
            for path, document in documents.items():
                with self.subTest(page=str(path), retained=retained):
                    # the benchmark measures rcp; it does not argue with its own runner
                    for phrase in ('self-reported', 'attested', 'honest', 'Candidate code', 'About these numbers'):
                        self.assertNotIn(phrase, document)
            for name in ('index.html', 'setups.html'):
                page = pages[Path('aws-benchmarks') / name]
                self.assertNotIn('class="note"', page)
                self.assertNotIn('broad variance', page)
                self.assertNotIn('90-day AWS lifecycle', page)
        # how each run's copies were checked stays a fact of that run
        page = pages[Path('aws-benchmarks/runs/repo-655073755-run-43200000001.html')]
        self.assertIn('Not verified: a copy counts when rcp exits cleanly and reports the expected file count.', page)

    def test_public_history_hides_a_legacy_worker_time_it_cannot_show_safely(self):
        value = self.aws_record()
        value['timestamp'] = '1999-01-01\u202e00:00:00+00:00'
        history = self.aws_history({value['run_key'] + '.json': ('100644', value)})
        result = self.build('--aws-history', str(history))
        self.assertEqual(result.returncode, 0, result.stderr)
        for relative in ('aws-benchmarks/index.html', 'aws-benchmarks/runs/' + value['run_key'] + '.html'):
            text = (self.output / relative).read_text()
            self.assertIn('consistency checks passed', text)
            self.assertNotIn('1999-01-01', text)
            self.assertNotIn('\u202e', text)

    def test_unavailable_evidence_is_not_labeled_as_a_failed_workload(self):
        value = self.aws_record('125', passed=False)
        value.update(schema='rcp-production-public-report-v2', qualification_outcome='evidence-unavailable',
            note='Safely retired with unavailable evidence; workload success or failure is unknown.')
        repository = self.aws_history({value['run_key'] + '.json': ('100644', value)})
        result = self.build('--aws-history', str(repository))
        self.assertEqual(result.returncode, 0, result.stderr)
        index = (self.output / 'aws-benchmarks/index.html').read_text()
        self.assertIn('unavailable; workload outcome unknown', index)
        self.assertNotIn('failed; excluded from performance history', index)
        record = self.output / 'aws-benchmarks/records' / (value['run_key'] + '.json')
        self.assertEqual(json.loads(record.read_text()), value)
        page = self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')
        self.assertIn('unavailable; workload outcome unknown', page.read_text())
        self.assertNotIn('<td>failed</td>', page.read_text())

    def test_aws_public_record_strings_are_escaped(self):
        value = self.aws_record()
        value['identity']['suite'] = '<script>alert(1)</script>'
        value['comparison'] = '<img src=x onerror=alert(1)>'
        repository = self.aws_history({value['run_key'] + '.json': ('100644', value)})
        result = self.build('--aws-history', str(repository))
        self.assertEqual(result.returncode, 0, result.stderr)
        for page in (self.output / 'aws-benchmarks/index.html',
                     self.output / 'aws-benchmarks/runs' / (value['run_key'] + '.html')):
            text = page.read_text()
            self.assertIn('&lt;script&gt;', text)
            self.assertNotIn('<img src=x', text)
            self.assertNotIn('<script>alert', text)

    def test_invalid_aws_history_fails_before_writing_site(self):
        value = self.aws_record()
        for records in (
            {'repo-655073755-run-123.json': ('120000', 'outside.json')},
            {'repo-1-run-123.json': ('100644', value)},
            {'repo-655073755-run-124.json': ('100644', value)},
            {'repo-655073755-run-123.json': ('100644', dict(value, private='unexpected'))},
            {'repo-655073755-run-123.json': ('100644', '{malformed')},
            {'unexpected.html': ('100644', '<script>raw retained HTML</script>')},
        ):
            with self.subTest(records=records):
                repository = self.aws_history(records)
                result = self.build('--aws-history', str(repository))
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.output.exists())

    def test_aws_history_keeps_depot_dashboard_bytes_and_navigation_separate(self):
        self.test_preserves_existing_benchmark_dashboard()
        history = self.output / 'ci-benchmarks'
        prior = {path.name: path.read_bytes() for path in history.iterdir()}
        value = self.aws_record()
        repository = self.aws_history({value['run_key'] + '.json': ('100644', value)})
        result = self.build('--with-benchmark-history', '--aws-history', str(repository))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual({path.name: path.read_bytes() for path in history.iterdir()}, prior)
        header = next(attrs for tag, attrs in Elements((self.output / 'index.html').read_text()).tags if tag == 'header')
        self.assertEqual(header['class'], 'site-header')
        links = [attrs.get('href', '') for tag, attrs in Elements((self.output / 'reports/index.html').read_text()).tags if tag == 'a']
        self.assertIn('../aws-benchmarks/index.html', links)
        self.assertFalse(any('ci-benchmarks' in link for link in links))

    def test_report_links_and_assets_work_under_a_project_prefix(self):
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        page = self.output / 'reports/performance/index.html'
        elements = Elements(page.read_text())
        images = [attrs['src'] for tag, attrs in elements.tags if tag == 'img']
        self.assertIn('../figures/copy.svg', images)
        for image in images:
            self.assertFalse(image.startswith('/'))
            self.assertTrue((page.parent / image).is_file(), image)
        links = [attrs['href'] for tag, attrs in elements.tags if tag == 'a']
        self.assertIn('https://github.com/wykurz/rcp/blob/main/README.md#usage', links)
        self.assertIn('../index.html', links)
        self.assertIn('../figures/copy.svg', links)
        index = Elements((self.output / 'reports/index.html').read_text())
        self.assertIn('performance/index.html', [attrs.get('href') for tag, attrs in index.tags if tag == 'a'])
        self.assertEqual((self.output / 'reports/figures/copy.svg').read_bytes(), (self.docs / 'figures/copy.svg').read_bytes())
        self.assertFalse(list(self.output.rglob('*.png')))

    def test_heading_navigation_has_unique_working_targets(self):
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        elements = Elements((self.output / 'reports/performance/index.html').read_text())
        ids = [attrs['id'] for _, attrs in elements.tags if 'id' in attrs]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertIn('local-copies', ids)
        self.assertIn('local-copies-1', ids)
        anchors = [attrs['href'][1:] for tag, attrs in elements.tags if tag == 'a' and attrs.get('href', '').startswith('#')]
        self.assertIn('local-copies', anchors)
        self.assertIn('local-copies-1', anchors)
        self.assertTrue(set(anchors) <= set(ids))

    def test_preserves_existing_benchmark_dashboard(self):
        history = self.output / 'ci-benchmarks'
        history.mkdir(parents=True)
        (history / 'index.html').write_text('existing dashboard')
        (history / 'history.json').write_text('{"runs": []}')
        for name in ('changes.json', 'changes.md', 'changes.html'):
            (history / name).write_text('existing ' + name)
        result = self.build('--with-benchmark-history')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((history / 'index.html').read_text(), 'existing dashboard')
        self.assertEqual((history / 'history.json').read_text(), '{"runs": []}')
        for name in ('history.json', 'changes.json', 'changes.md'):
            self.assertEqual((self.output / name).read_bytes(), (history / name).read_bytes())
        self.assertIn('ci-benchmarks/changes.html', (self.output / 'changes.html').read_text())
        self.assertIn('Fast file operations.', (self.output / 'index.html').read_text())

    def test_history_navigation_does_not_depend_on_dashboard_metadata(self):
        from benchmarks.report import render
        from benchmarks.test_report import sample_run
        run = sample_run()
        run['context']['runner_label'] = 'rcp-report-index'
        source = self.root / 'results.json'
        source.write_text(json.dumps(run))
        history = self.output / 'ci-benchmarks'
        render(source, history, '../reports/index.html')
        dashboard = (history / 'index.html').read_bytes()
        result = self.build('--with-benchmark-history')
        self.assertEqual(result.returncode, 0, result.stderr)
        page = Elements((self.output / 'reports/performance/index.html').read_text())
        self.assertIn('../../index.html#top', [attrs.get('href') for tag, attrs in page.tags if tag == 'a'])
        self.assertEqual((history / 'index.html').read_bytes(), dashboard)

    def test_repeated_builds_keep_ci_history_out_of_public_navigation(self):
        for _ in range(2):
            result = self.build()
            self.assertEqual(result.returncode, 0, result.stderr)
            page = Elements((self.output / 'reports/performance/index.html').read_text())
            self.assertNotIn('Benchmark history', (self.output / 'reports/performance/index.html').read_text())
            self.assertFalse(any('ci-benchmarks' in attrs.get('href', '') for _, attrs in page.tags))

    def test_landing_links_and_assets_resolve_with_a_shared_report_header(self):
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        landing = (self.output / 'index.html').read_text()
        self.assertIn('Fast file operations.', landing)
        self.assertIn('local rcp and cp both take about 2.5 seconds', landing)
        self.assertNotIn('http-equiv="refresh"', landing)
        for tool in ('rcp', 'rrm', 'rchm', 'rcmp', 'rlink', 'filegen'):
            self.assertIn(tool, landing)
        for page in self.output.rglob('*.html'):
            elements = Elements(page.read_text())
            self.assertEqual(len([1 for tag, attrs in elements.tags if tag == 'header']), 1)
            for tag, attrs in elements.tags:
                value = attrs.get('href') if tag in {'a', 'link'} else attrs.get('src')
                if not value:
                    continue
                url = urlsplit(value)
                if url.scheme or url.netloc:
                    continue
                self.assertFalse(url.path.startswith('/'), value)
                target = (page.parent / unquote(url.path)).resolve() if url.path else page
                if target.is_dir():
                    target /= 'index.html'
                self.assertTrue(target.is_file(), (page, value))
                if url.fragment and target.suffix == '.html':
                    ids = [attrs.get('id') for _, attrs in Elements(target.read_text()).tags]
                    self.assertIn(unquote(url.fragment), ids, (page, value))
            styles = [attrs['href'] for tag, attrs in elements.tags if tag == 'link' and attrs.get('rel') == 'stylesheet']
            self.assertTrue(any(value.endswith('/site.css') for value in styles))
        links = [attrs.get('href') for tag, attrs in Elements(landing).tags if tag == 'a']
        self.assertIn('#top', links)
        self.assertIn('#tools', links)
        self.assertIn('reports/performance/index.html', links)

    def test_missing_featured_report_fails_before_writing_the_site(self):
        (self.docs / 'performance-results.md').unlink()
        result = self.build()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing landing-page report', result.stderr)
        self.assertFalse(self.output.exists())

    def test_renamed_landing_and_header_readme_sections_fail_before_writing(self):
        readme = self.repo / 'README.md'
        original = readme.read_text()
        for heading in ('Examples', 'Documentation', 'Copy semantics', 'Permissions and ownership (`rchm`)'):
            with self.subTest(heading=heading):
                readme.write_text(original.replace(heading, 'Renamed section'))
                result = self.build()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Missing repository section', result.stderr)
                page = 'reports/index.html' if heading == 'Documentation' else 'index.html'
                self.assertIn(f'section in {page}:', result.stderr)
                self.assertFalse(self.output.exists())

    def test_absolute_repository_links_in_report_bodies_are_still_checked(self):
        report = self.docs / 'performance.md'
        original = report.read_text()
        for reference in ('https://github.com/wykurz/rcp#renamed',
                          'https://github.com/wykurz/rcp/blob/main/README.md#renamed'):
            with self.subTest(reference=reference):
                report.write_text(original + f'\n[Guide]({reference})\n')
                result = self.build()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Missing repository section in reports/performance/index.html:', result.stderr)
                self.assertIn(reference, result.stderr)
                self.assertFalse(self.output.exists())

    def test_featured_measurements_follow_report_tables_and_share_a_chart_scale(self):
        report = self.docs / 'performance.md'
        report.write_text(report.read_text().replace('519.931', '1,200.000').replace('5,966.359', '12,000.000')
                          .replace('1,024,000', '2,048,000').replace('1.024 TB', '2.048 TB')
                          .replace('2.484', '4.000'))
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        landing = (self.output / 'index.html').read_text()
        self.assertIn('20.0 min', landing)
        self.assertIn('200.0 min', landing)
        self.assertIn('--bar-width: 10.0%', landing)
        self.assertIn('--bar-width: 100.0%', landing)
        self.assertIn('2,048,000 files × 1 MB (2.048 TB)', landing)
        self.assertIn('rcp takes about 4.0 seconds', landing)
        self.assertNotIn('October 2026 measurements', landing)

    def test_missing_or_ambiguous_featured_measurement_fails_before_writing(self):
        report = self.docs / 'performance.md'
        original = report.read_text()
        row = '| 1 MB | rcp auto | 519.931 |'
        for replacement in ('', row + '\n' + row, row.replace('519.931', 'NaN')):
            with self.subTest(replacement=replacement):
                report.write_text(original.replace(row, replacement))
                result = self.build()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('landing-page measurement', result.stderr)
                self.assertFalse(self.output.exists())

    def test_combined_build_requires_an_existing_dashboard(self):
        result = self.build('--with-benchmark-history')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing benchmark dashboard', result.stderr)
        self.assertFalse(self.output.exists())

    def test_old_dashboard_bookmarks_preserve_run_targets_without_redirecting_public_anchors(self):
        if not shutil.which('node'):
            self.skipTest('Node is unavailable for redirect execution')
        from benchmarks.report import render
        from benchmarks.test_report import sample_run
        source = self.root / 'results.json'
        source.write_text(json.dumps(sample_run()))
        render(source, self.output / 'ci-benchmarks', '../reports/index.html')
        result = self.build('--with-benchmark-history')
        self.assertEqual(result.returncode, 0, result.stderr)
        script = r'''
const fs = require('fs'), vm = require('vm'), assert = require('node:assert/strict');
function redirect(page, fragment, nextFragment) {
  const code = fs.readFileSync(page, 'utf8').match(/<script id="legacy-dashboard">([\s\S]*?)<\/script>/)[1];
  const targets = [];
  const location = {hash: fragment, search: '?from=summary', replace: value => targets.push(value)};
  let changed;
  vm.runInNewContext(code, {location, window: {addEventListener(event, handler) {
    assert.equal(event, 'hashchange'); changed = handler;
  }}});
  if (nextFragment) { location.hash = nextFragment; changed(); }
  return targets;
}
for (const hash of ['', '#top', '#tools', '#performance', '#get-started']) {
  assert.deepEqual(redirect(process.argv[1], hash), []);
}
assert.deepEqual(redirect(process.argv[1], '#run-old-id'), ['ci-benchmarks/index.html?from=summary#run-old-id']);
assert.deepEqual(redirect(process.argv[1], '#tools', '#run-another-id'), ['ci-benchmarks/index.html?from=summary#run-another-id']);
assert.deepEqual(redirect(process.argv[2], '#results'), ['ci-benchmarks/changes.html?from=summary#results']);
'''
        result = subprocess.run(['node', '-e', script, str(self.output / 'index.html'),
                                 str(self.output / 'changes.html')], text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_all_command_examples_are_available_without_javascript(self):
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        elements = Elements((self.output / 'index.html').read_text())
        panels = [attrs for _, attrs in elements.tags if attrs.get('role') == 'tabpanel']
        self.assertEqual({panel['id'] for panel in panels}, {'panel-rcp', 'panel-rrm', 'panel-rchm'})
        self.assertTrue(all('hidden' not in panel for panel in panels))
        controls = [attrs for _, attrs in elements.tags if attrs.get('role') == 'tablist']
        self.assertTrue(all('hidden' in attrs for attrs in controls))

    def test_theme_choice_survives_navigation_and_blocked_storage(self):
        if not shutil.which('node'):
            self.skipTest('Node is unavailable for theme execution')
        from benchmarks.report import render
        from benchmarks.test_report import sample_run
        source = self.root / 'results.json'
        source.write_text(json.dumps(sample_run()))
        render(source, self.output / 'ci-benchmarks', '../reports/index.html')
        result = self.build('--with-benchmark-history')
        self.assertEqual(result.returncode, 0, result.stderr)
        pages = [self.output / path for path in ('index.html', 'ci-benchmarks/index.html', 'ci-benchmarks/changes.html', 'reports/index.html',
                                                'reports/performance/index.html')]
        for page in pages:
            controls = [attrs for tag, attrs in Elements(page.read_text()).tags
                        if tag == 'button' and 'data-theme-toggle' in attrs]
            self.assertEqual(len(controls), 1, page)
            self.assertEqual(controls[0]['type'], 'button')
            self.assertIn('hidden', controls[0])
        script = r'''
const fs = require('fs'), vm = require('vm'), assert = require('node:assert/strict');
const pages = process.argv.slice(1).map(path => fs.readFileSync(path, 'utf8'));
const saved = new Map();
const storage = {getItem: key => saved.get(key), setItem: (key, value) => saved.set(key, value)};
function open(html, localStorage) {
  const code = html.match(/<script id="site-theme">([\s\S]*?)<\/script>/)[1];
  const button = {hidden: true, attributes: {}, textContent: '',
    setAttribute(key, value) { this.attributes[key] = value; },
    addEventListener(event, handler) { assert.equal(event, 'click'); this.click = handler; }};
  const document = {documentElement: {dataset: {}},
    querySelector: selector => { assert.equal(selector, '[data-theme-toggle]'); return button; },
    addEventListener(event, handler) { assert.equal(event, 'DOMContentLoaded'); this.ready = handler; }};
  const window = {addEventListener(event, handler) { assert.equal(event, 'pageshow'); this.restore = handler; }};
  vm.runInNewContext(code, {document, window, localStorage});
  const beforeReady = document.documentElement.dataset.theme;
  document.ready();
  assert.equal(button.hidden, false);
  return {button, beforeReady, theme: () => document.documentElement.dataset.theme,
    back: () => window.restore?.({persisted: true})};
}
const first = open(pages[0], storage);
assert.equal(first.beforeReady, 'dark');
assert.equal(first.button.attributes['aria-label'], 'Switch to light theme');
first.button.click();
assert.equal(first.theme(), 'light');
assert.equal(first.button.attributes['aria-label'], 'Switch to dark theme');
for (const html of pages) {
  const page = open(html, storage);
  const cached = open(html, storage);
  assert.equal(page.beforeReady, 'light');
  page.button.click();
  assert.equal(page.theme(), 'dark');
  cached.back();
  assert.equal(cached.theme(), 'dark');
  assert.equal(cached.button.attributes['aria-label'], 'Switch to light theme');
  assert.equal(open(html, storage).beforeReady, 'dark');
  page.button.click();
}
for (const value of ['invalid', 'system', '']) {
  for (const key of saved.keys()) saved.set(key, value);
  assert.equal(open(pages[0], storage).beforeReady, 'dark');
}
for (const localStorage of [undefined, {
  getItem() { throw new Error('storage denied'); },
  setItem() { throw new Error('storage denied'); }
}, {getItem() { return 'light'; }, setItem() { throw new Error('quota exceeded'); }}]) {
  for (const html of pages) {
    const page = open(html, localStorage);
    page.button.click();
    assert.notEqual(page.theme(), page.beforeReady);
  }
}
'''
        result = subprocess.run(['node', '-e', script, *map(str, pages)], text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_missing_figure_fails_build(self):
        (self.docs / 'figures/copy.svg').unlink()
        result = self.build()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing report reference', result.stderr)
        self.assertFalse((self.output / 'reports/performance/index.html').exists())

    def test_missing_repository_link_fails_build(self):
        (self.repo / 'README.md').unlink()
        result = self.build()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing repository reference', result.stderr)

    def test_renamed_repository_heading_fails_build(self):
        readme = self.repo / 'README.md'
        readme.write_text(readme.read_text().replace('# Usage', '# Getting started'))
        result = self.build()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing repository section', result.stderr)
        self.assertIn('../../README.md#usage', result.stderr)
        self.assertFalse((self.output / 'reports/performance/index.html').exists())

    def test_repository_section_links_support_formatting_and_duplicate_headings(self):
        with (self.repo / 'README.md').open('a') as readme:
            readme.write('\n## Local copy acceleration (`--reflink`)\n\n'
            '## Local copy acceleration (`--reflink`)\n')
        with (self.docs / 'performance.md').open('a') as document:
            document.write('\n[Reflink](../../README.md#local-copy-acceleration---reflink-1)\n')
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_fragment_only_images(self):
        with (self.docs / 'performance.md').open('a') as document:
            document.write('\n\n![Missing](#missing-figure)\n')
        result = self.build()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Report images must be local SVG files', result.stderr)

    def test_rejects_missing_report_section_links(self):
        for reference in ('#missing', 'performance.md#missing'):
            with self.subTest(reference=reference):
                report = self.docs / 'performance.md'
                report.write_text(report.read_text() + f'\n[Missing]({reference})\n')
                result = self.build()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Missing report section', result.stderr)

    def test_accepts_existing_local_and_cross_report_sections(self):
        with (self.docs / 'performance.md').open('a') as document:
            document.write('\n\n[Here](#local-copies-1)\n\n[Index](README.md#reports)\n')
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_preserved_measurement_packet_matches_original_checksums(self):
        evidence = Path(__file__).resolve().parent.parent / 'analysis/2026-10-11'
        origin = json.loads((evidence / 'packet-origin.json').read_text())
        packet = evidence / 'raw'
        manifest = (packet / 'SHA256SUMS').read_bytes()
        self.assertEqual(hashlib.sha256(manifest).hexdigest(), origin['packet_checksums_sha256'])
        expected_files = {'SHA256SUMS'}
        for line in manifest.decode().splitlines():
            expected, name = line.split(None, 1)
            name = name.lstrip('*')
            self.assertNotIn(name, expected_files)
            expected_files.add(name)
            self.assertEqual(hashlib.sha256((packet / name).read_bytes()).hexdigest(), expected, name)
        actual_files = {path.relative_to(packet).as_posix() for path in packet.rglob('*') if path.is_file()}
        self.assertEqual(actual_files, expected_files)
        self.assertEqual(len(actual_files), origin['files'])


if __name__ == '__main__':
    unittest.main()
