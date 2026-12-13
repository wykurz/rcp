"""Pages once a run copied between the EBS volumes: a page of those copies, and the tools and cp and rsync beside them."""

import re
import unittest
from unittest import mock

from benchmarks import matrix
from . import common, production_diagnostics as diagnostics, production_export as export, production_history as history
from . import test_matrix_diagnostics
from .test_ebs_cells import PREPARED
from .test_matrix_pages import matrix_example
from .test_production_history import figure, split
from .test_reference_pages import FAILED, every, other_tools, rows, runs, section, took
from .test_tool_cells import sampled_matrix
from .test_tool_pages import titles, weeks

SUITE, COMMISSION = "matrix-ebs-1", "matrix-commission-ebs"
FILE_SET, FIXTURE = "tiny-1k-700x1024-ebs", "commission-10k-ebs"
BEFORE = "matrix-all-local+tools+remote+tools+nfs+tools+memory+tools"
TOOLS = ("rcmp", "rlink", "rrm")
# rcp in 300 s, cp in 5.1 times that and rsync in 7 times that
TIMES = every(took(FILE_SET, "ebs", 290.0, 300.0, 301.0), took(FILE_SET, "ebs-cp", 1500.0, 1530.0, 1600.0),
              took(FILE_SET, "ebs-rsync", 2000.0, 2100.0, 2105.0))
TILE = "<h3 id='overview-ebs-" + FILE_SET + "'>"


def volumes(suite=SUITE, run="43500000001", at="2027-01-12T10:00:00+00:00", outcomes=None, adjust=TIMES):
    """A run of a suite with cells on the volumes, a month after the weekly runs of the fixtures."""
    return matrix_example(suite, run=run, at=at, outcomes=outcomes, adjust=adjust if suite == SUITE else None)


def storage_row(html):
    """What the first page says of the copies on other storage, beside the title of their row."""
    return re.search(r"<h2 id='overview-storage-title'>Copies on other storage</h2><span>(.*?)</span>", html).group(1)


class EbsTrendTests(unittest.TestCase):
    def test_the_cells_on_the_volumes_and_their_trend_are_named_once(self):
        cells = ["ebs", *("ebs-" + tool for tool in TOOLS)]
        # after the cells there were, and before those of cp and rsync, which stay last
        self.assertEqual(list(history.SCENARIOS)[16:20], cells)
        self.assertEqual(list(history.SCENARIOS)[20:], list(matrix.REFERENCES))
        self.assertEqual({scenario: history.SCENARIOS[scenario] for scenario in (*cells, "ebs-cp", "ebs-rsync")},
                         {"ebs": "Copy between EBS volumes",
                          "ebs-rcmp": "Compare with rcmp, after a copy between EBS volumes",
                          "ebs-rlink": "Hard-link with rlink, after a copy between EBS volumes",
                          "ebs-rrm": "Remove with rrm, after a copy between EBS volumes",
                          "ebs-cp": "Copy between EBS volumes by cp", "ebs-rsync": "Copy between EBS volumes by rsync"})
        self.assertEqual(set(cells[1:]), history.TOOL_CELLS - {cell for cell in history.TOOL_CELLS
                                                              if not cell.startswith("ebs-")})
        self.assertEqual({cell: history.REFERENCE_CELLS[cell] for cell in ("ebs-cp", "ebs-rsync")},
                         {"ebs-cp": ("ebs", "cp"), "ebs-rsync": ("ebs", "rsync")})
        self.assertEqual(list(history.REFERENCE_CELLS), list(matrix.REFERENCES))
        # a trend of its own, after those of the other kinds of copy and before the tools
        self.assertEqual(history.TRENDS, ("local", "remote", "nfs", "memory", "ebs", *TOOLS))
        self.assertEqual((history.cells("ebs"), history.ROWS["ebs"][:2]),
                         (("ebs",), ("Copies between EBS volumes", "ebs.html")))
        self.assertEqual(history.cells("rcmp")[-1], "ebs-rcmp")
        # it is plotted as a local copy is: one process, so duration, CPU time and peak memory
        self.assertEqual(history.panels("ebs"), history.panels("local"))
        self.assertEqual(history.COLUMNS["ebs"], history.COLUMNS["local"])
        self.assertEqual((history.OTHERS, history.OCCASIONAL), (("nfs", "memory", "ebs"), ("ebs",)))

    def test_no_weekly_run_measures_on_the_volumes(self):
        # the pages say of these copies that they are measured when asked for: so they are
        on_volumes = {suite for suite, cells in common.MATRIX_SUITES.items()
                      if any(common.matrix_storage(scenario) == "ebs" for _, scenario in cells)}
        self.assertEqual(on_volumes, set(common.MATRIX_EBS_SUITES))
        self.assertEqual(on_volumes, {SUITE, COMMISSION})
        self.assertNotIn(common.MATRIX_WEEKLY, on_volumes)
        self.assertFalse(history.weekly("ebs"))
        self.assertEqual({kind for kind in history.OTHERS if not any(
            common.matrix_storage(scenario) == kind for suite, cells in common.MATRIX_SUITES.items()
            if suite not in on_volumes for _, scenario in cells)}, set(history.OCCASIONAL))

    def test_the_file_set_of_the_volumes_belongs_to_no_generation_and_decides_none(self):
        self.assertEqual(history.ON_EBS, {FILE_SET: "1 KB files on EBS"})
        self.assertEqual({case for case, _ in common.MATRIX_SUITES[SUITE]}, {FILE_SET})
        self.assertEqual(history.NAMES[FILE_SET], "1 KB files on EBS")
        # the fixture of the commissioning suite has no trend, as no fixture has
        self.assertEqual({case for case, _ in common.MATRIX_SUITES[COMMISSION]}, {FIXTURE})
        self.assertNotIn(FIXTURE, history.NAMES)
        first, sized = history.GENERATIONS
        for sets in history.GENERATIONS:
            self.assertNotIn(FILE_SET, {*sets.cases, *sets.other, *(case for cases in sets.plotted.values()
                                                                     for case in cases)})
            # whichever generation the pages show, the copies and the tools are plotted on it
            self.assertEqual(history.plotted("ebs", sets), (FILE_SET,))
            for tool in TOOLS:
                self.assertEqual(history.plotted(tool, sets), (*sets.plotted[tool], FILE_SET))
            for kind in ("local", "remote", "nfs", "memory"):
                self.assertNotIn(FILE_SET, history.plotted(kind, sets))
        # a run on it changes nothing about which file sets are the current ones
        run = volumes()
        self.assertIs(history.generation(split(weeks(2, suite=BEFORE) + [run])[0]), first)
        self.assertIs(history.generation(runs(run)[0]), sized)
        self.assertIs(history.generation(split([run])[0]), first)

    def test_the_page_plots_the_copies_as_it_plots_local_ones(self):
        records, companions = runs(volumes())
        self.assertEqual(history.present(records), ("local", "remote", "nfs", "ebs", *TOOLS))
        html = history.render(records, companions, history.EBS)
        self.assertEqual(titles(html), ["1 KB files on EBS"])
        text = section(html, FILE_SET)
        self.assertIn("<p class='dataset'>716,800 files of 1 KB each (716.8 MB), copied by rcp with default settings "
                      "from one EBS volume to another, each of the general-purpose kind (gp3) with 3,000 IOPS and "
                      "125 MiB/s · 1 run</p>", text)
        self.assertEqual(re.findall(r"data-history-metric='([a-z_]+)'", text), ["duration", "cpu", "memory"])
        self.assertIn("<p class='value'>300.0 <span class='unit'>s</span></p>", figure(text, "duration"))
        self.assertIn("12 Jan 2027 · first run on this line", figure(text, "duration"))
        self.assertNotIn("outside these trends", html)
        # the run is a point of no other kind of copy
        for kind in ("local", "remote", "nfs"):
            self.assertNotIn("43500000001", history.render(records, companions, kind))
        # a second run continues the line
        again = volumes(run="43600000001", at="2027-02-09T10:00:00+00:00",
                        adjust=took(FILE_SET, "ebs", 280.0, 285.0, 290.0))
        html = history.render(*runs(volumes(), again), history.EBS)
        self.assertIn("· 2 runs</p>", section(html, FILE_SET))
        self.assertIn("9 Feb 2027 · -5.00% vs previous point", figure(section(html, FILE_SET), "duration"))

    def test_the_figures_of_the_volumes_are_those_the_pages_are_told(self):
        configured = dict(diagnostics.CONFIGURED_STORAGE, ebs_iops=6000, ebs_throughput_mibps=250)
        with mock.patch.object(diagnostics, "CONFIGURED_STORAGE", configured):
            html = history.render(*runs(volumes()), history.EBS)
        self.assertIn("(gp3) with 6,000 IOPS and 250 MiB/s · 1 run</p>", html)

    def test_it_says_what_cp_and_rsync_took_between_the_same_volumes(self):
        html = history.render(*runs(volumes()), history.EBS)
        part = other_tools(html, FILE_SET)
        # every run of these cells measures cp and rsync again: no page says that it happened once
        self.assertIn("<p>What <code>cp</code> and <code>rsync</code> took for this copy, between the same two volumes "
                      "and after rcp. Measured for reference: run "
                      "<a href='runs/repo-655073755-run-43500000001.html'>43500000001-1</a> on "
                      "<time datetime='2027-01-12T10:00:00Z'>12 Jan 2027</time>, with ", part)
        self.assertEqual(rows(part), [["Tool", "Took", "Against rcp"], ["rcp", "5 min 00 s", ""],
                                      ["<code>cp -a</code>", "25 min 30 s", "5.1 times as long"],
                                      ["<code>rsync -a</code>", "35 min 00 s", "7 times as long"]])
        # and the first page says where to look for them
        self.assertIn("<p class='window'>What <code>cp</code> and <code>rsync</code> take for the same copies was "
                      "measured for reference: see the page of each kind of copy.</p>",
                      history.overview(*runs(volumes())))
        # a second run is the one the part shows
        again = volumes(run="43600000001", at="2027-02-09T10:00:00+00:00")
        part = other_tools(history.render(*runs(volumes(), again), history.EBS), FILE_SET)
        self.assertIn("Measured for reference: run <a href='runs/repo-655073755-run-43600000001.html'>43600000001-1</a> "
                      "on <time datetime='2027-02-09T10:00:00Z'>9 Feb 2027</time>", part)
        self.assertNotIn("once", part)

    def test_each_tool_page_gains_the_file_set_once_a_run_timed_the_tool_there(self):
        before, after = runs(), runs(volumes())
        for tool, did in (("rcmp", "compared with their source by rcmp, by file size, after each copy"),
                          ("rlink", "hard-linked into a new tree by rlink after each copy"),
                          ("rrm", "removed by rrm after each copy")):
            with self.subTest(tool=tool):
                self.assertNotIn("EBS", history.render(*before, tool))
                html = history.render(*after, tool)
                self.assertEqual(titles(html), [*titles(history.render(*before, tool)), "1 KB files on EBS"])
                self.assertIn("<p class='dataset'>716,800 files of 1 KB each (716.8 MB), " + did + " · 1 run</p>",
                              section(html, FILE_SET))
                self.assertNotIn("outside these trends", html)
        # whichever file sets the pages show as the current ones
        html = history.render(*split(weeks(2, suite=BEFORE) + [volumes()]), "rrm")
        self.assertEqual(titles(html)[-2:], ["1 KB files in memory", "1 KB files on EBS"])

    def test_the_first_page_has_its_tile_and_says_when_it_was_last_measured(self):
        html = history.overview(*runs(volumes()))
        self.assertEqual(storage_row(html), "between two NFS mounts, and last on 12 Jan 2027 between two EBS volumes")
        self.assertIn(TILE + "<a href='ebs.html#history-" + FILE_SET + "' aria-label='1 KB files on EBS, ebs copies'>"
                      "1 KB files on EBS</a></h3><p class='value'>300.0 <span class='unit'>s</span></p>", html)
        self.assertEqual(re.findall(r"data-overview='([a-z]+)'", html),
                         ["local"] * 3 + ["remote"] * 3 + ["nfs", "ebs", *TOOLS])
        # a tool keeps its one tile, on the file set with the most files
        for tool in TOOLS:
            self.assertNotIn("overview-" + tool + "-" + FILE_SET, html)
        # a kind that the weekly runs had and have no more says until when; this one never was theirs
        html = history.overview(*split(weeks(2, suite=BEFORE) + [volumes()]))
        self.assertEqual(storage_row(html), "between two NFS mounts, and until 30 Nov 2026 between two filesystems in "
                                            "memory, and last on 12 Jan 2027 between two EBS volumes")
        # the row is there for these copies alone, when no run measured on other storage
        html = history.overview(*split(weeks(1, suite="matrix-all-local+tools+remote+tools") + [volumes()]))
        self.assertEqual(storage_row(html), "last on 12 Jan 2027 between two EBS volumes")
        self.assertEqual(re.findall(r"data-overview='([a-z]+)'", html), ["local"] * 4 + ["remote"] * 4 + ["ebs", *TOOLS])
        # before such a run the first page says nothing of the volumes
        self.assertNotIn("EBS", history.overview(*runs()))

    def test_a_commissioning_run_opens_no_page(self):
        # no weekly run would follow to fill it: the run is on its own page and in the list of runs
        run = volumes(COMMISSION, run="43450000001", at="2026-12-16T10:00:00+00:00")
        records, companions = runs(run)
        self.assertEqual(history.present(records), history.present(runs()[0]))
        self.assertEqual(history.present(split([run])[0]), ("local",))
        self.assertNotIn("EBS", history.overview(records, companions))
        for tool in TOOLS:
            self.assertNotIn("EBS", history.render(records, companions, tool))
        # the runs of the commissioning suites of the kinds that weekly runs measure open theirs, as they did
        for suite, kinds in (("matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools",
                              ("local", "remote", "nfs", "memory", *TOOLS)),
                             ("matrix-commission-reference", ("local", "remote", "nfs"))):
            self.assertEqual(history.present(split([matrix_example(suite)])[0]), kinds)

    def test_a_run_that_only_tried_opens_the_page_and_gives_no_date(self):
        nothing = {number: FAILED for number in range(len(common.MATRIX_SUITES[SUITE]))}
        records, companions = runs(volumes(outcomes=nothing))
        self.assertIn("ebs", history.present(records))
        self.assertIn("<p class='empty'>No qualified ebs runs yet for 1 KB files on EBS.</p>",
                      history.render(records, companions, history.EBS))
        html = history.overview(records, companions)
        self.assertEqual(storage_row(html), "between two NFS mounts, and between two EBS volumes")
        self.assertIn(TILE + "1 KB files on EBS</h3></figcaption><p class='delta'>No qualified run yet.</p>", html)
        self.assertIsNone(history.last_day(records, companions, history.EBS))
        self.assertEqual(history.last_day(*runs(volumes()), history.EBS), "12 Jan 2027")


class EbsRunPageTests(unittest.TestCase):
    def test_the_run_page_lists_its_cells_and_sets_cp_and_rsync_beside_rcp(self):
        record, extra = volumes()
        html = export.render(record, diagnostics=extra)
        for scenario, median in (("Copy between EBS volumes", "300.000"),
                                 ("Remove with rrm, after a copy between EBS volumes", "603.200"),
                                 ("Copy between EBS volumes by cp", "1530.000"),
                                 ("Copy between EBS volumes by rsync", "2100.000")):
            self.assertIn("<tr><td>1 KB files on EBS</td><td>" + scenario + "</td><td>measured</td><td>" + median +
                          "</td>", html)
        start = html.index("<h3 id='reference'>cp and rsync beside rcp</h3>")
        self.assertEqual(rows(html[start:html.index("</table>", start)]), [
            ["File set", "Copy", "rcp", "<code>cp -a</code>", "<code>rsync -a</code>"],
            ["1 KB files on EBS", "Copy between EBS volumes", "5 min 00 s", "25 min 30 s<br>5.1 times as long",
             "35 min 00 s<br>7 times as long"]])
        # the run as a point of each of its trends
        self.assertEqual(re.findall(r"<h3>(1 KB files on EBS[^<]*)</h3>", html),
                         ["1 KB files on EBS · Copy between EBS volumes", "1 KB files on EBS · Compare with rcmp",
                          "1 KB files on EBS · Hard-link with rlink", "1 KB files on EBS · Remove with rrm"])
        self.assertEqual(set(history.point(record, extra, "ebs")), {FILE_SET})
        self.assertEqual(history.point(record, extra, "rrm")[FILE_SET]["duration"]["samples"], 3)
        self.assertEqual(history.point(record, extra, "local"), {})

    def test_the_run_page_of_a_commissioning_run_names_its_cells_and_no_trend(self):
        record, extra = volumes(COMMISSION)
        html = export.render(record, diagnostics=extra)
        self.assertIn("<tr><td><code>" + FIXTURE + "</code></td><td>Copy between EBS volumes</td><td>measured</td>",
                      html)
        self.assertIn("<td><code>" + FIXTURE + "</code></td><td>Copy between EBS volumes by rsync</td>", html)
        self.assertNotIn("This run as one history point", html)
        self.assertEqual([history.point(record, extra, trend) for trend in history.TRENDS], [{}] * 8)

    def test_where_the_time_went_names_the_copies_between_the_volumes(self):
        raw, _ = sampled_matrix(SUITE, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        record, _ = matrix_example(SUITE)
        extra = diagnostics.derive(record, b"archive", raw, dict(test_matrix_diagnostics.WORKER,
                                                                  other_storage=dict(ebs=PREPARED)))
        html = history.time_use_html(diagnostics.time_use(extra, record))
        for name in ("Copies between EBS volumes", "Compare with rcmp", "Hard-link with rlink", "Remove with rrm",
                     "Copies by cp", "Copies by rsync", "Emptying the page cache before a command", "1 KB files on EBS"):
            self.assertIn("<tr><td>" + name + "</td>", html)
        self.assertNotIn("<code>", html)
        # the counters of the arrays say nothing of a copy between the volumes: such a run has no table of them
        figures = diagnostics.storage_use(extra, record)
        self.assertEqual({row["case_id"] for row in figures}, {FILE_SET})
        for sets in history.GENERATIONS:
            self.assertEqual(history.storage_html("43500000001-1", "runs/x.html", figures, sets), "")


class EbsSetupPageTests(unittest.TestCase):
    def configuration(self, **options):
        return diagnostics.configuration_html([], remote=True, tools=True, elsewhere=True, sized=True, reference=True,
                                              **options)

    def test_the_setup_page_describes_the_volumes_once_a_run_has_cells_on_them(self):
        html = self.configuration(volumes=True)
        start = html.index("<li><strong>EBS volumes.</strong>")
        item = html[start:html.index("</li>", start)]
        for said in ("run when asked and not every week",
                     "copies a file set from one EBS volume to another, times the other tools on that copy and has "
                     "<code>cp</code> and <code>rsync</code> make the same copy",
                     "two such volumes beside its arrays, 64 GiB each, of the general-purpose kind (gp3)",
                     "3,000 I/O operations a second and 125 MiB/s",
                     "formatted ext4 for the run, one as the source and one as the destination",
                     "a request that counts against those limits"):
            self.assertIn(said, item)
        # after the storage that the weekly runs have
        self.assertLess(html.index("<strong>Network filesystem.</strong>"), start)
        self.assertIn("<tr><td>1 KB on EBS</td><td>716,800</td><td>1,000</td><td>716.8 MB</td></tr></tbody>", html)
        self.assertIn("so many small directories are what a parallel tool can work on there. The file set on the EBS "
                      "volumes has the same shape.", html)
        self.assertIn("Linux cache dropping occurs before every copy and, on the network filesystem and on the EBS "
                      "volumes, before every run of a tool: what the machine still remembers of a tree decides how "
                      "many requests a tool sends for it. No cache is dropped for the filesystems in memory.", html)
        self.assertIn("<li id='reference'><strong>cp and rsync.</strong> Suites that are run when asked and not every "
                      "week copy each of their file sets with two more tools, to say what they take here: ", html)

    def test_the_setup_page_is_what_it_was_until_then(self):
        html = self.configuration()
        self.assertEqual(html, self.configuration(volumes=False))
        # the root disk of the worker is the one volume it had
        self.assertEqual([said.strip() for said in re.findall(r"[^.>]*\bEBS\b[^.<]*", html)],
                         ["The separate encrypted 16 GiB gp3 EBS root disk holds the OS and tools; it is not the "
                          "benchmark data disk"])
        self.assertIn("on the network filesystem, before every run of a tool: what a client still remembers", html)
        self.assertIn("<li id='reference'><strong>cp and rsync.</strong> One suite, run when asked and not every week, "
                      "copies each file set with two more tools", html)
        # and a site without cells on other storage has no flag to describe the volumes by
        plain = diagnostics.configuration_html([])
        self.assertNotIn("EBS volumes", plain)

    def test_what_the_setup_page_says_of_the_volumes_is_what_the_worker_is_told(self):
        shape = diagnostics.MATRIX_CASE_SHAPES[FILE_SET]
        files = shape["files_per_leaf"]
        for width in shape["directory_widths"]:
            files *= width
        self.assertEqual((files, shape["file_size_bytes"], files * shape["file_size_bytes"]),
                         (716_800, 1_000, 716_800_000))
        self.assertEqual(shape, diagnostics.MATRIX_CASE_SHAPES["tiny-1k-700x1024"])
        configured = dict(diagnostics.CONFIGURED_STORAGE, ebs_bytes=128 * 1024 ** 3, ebs_iops=6000,
                          ebs_throughput_mibps=250)
        with mock.patch.object(diagnostics, "CONFIGURED_STORAGE", configured):
            html = self.configuration(volumes=True)
        self.assertIn("128 GiB each, of the general-purpose kind (gp3) with what such a volume allows by default: "
                      "6,000 I/O operations a second and 250 MiB/s.", html)


if __name__ == "__main__":
    unittest.main()
