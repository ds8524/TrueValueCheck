# True Value Check

Re-marks the value and LTV of New York City apartment loans in CMBS whose appraisals have gone stale, using public data only. A project by Danil Singh and Cris Loleng for AI for Real Estate, Fall 2026.

The live page is served from the `docs` folder of this repository through GitHub Pages. It has two views, Overview and The tool.

Every figure is a model estimate for screening, not an appraisal and not investment advice. Owner, borrower and lender names come from public New York City records.

## Run guide

Re-marks the value and LTV of NYC multifamily CMBS loans with stale appraisals, using public data only.

## What you need
- Python 3.10 or later
- `pip install -r requirements.txt` (pandas and numpy; nothing else)
- An internet connection. No logins, keys or paid data.

## Run it
```
python pipeline.py all
```
The package ships with the downloads already cached in `data/`, so this takes about 8 minutes.
It writes one page to `docs/index.html`, plus its data in `docs/loans.json`. The page has two views: Overview (the project website) and The tool. Add `#tool` to the address to open the tool directly.

To run one step: `python pipeline.py panel` (or `trusts`, `edgar`, `panel`, `city`, `index`, `screen`, `owners`, `app`).

## See the app
```
cd docs
python -m http.server 8000
```
Open http://localhost:8000. Opening `index.html` by double-click will not load the loan list; it needs the local server.

## The steps
| Step | What it does | Source | Time |
|---|---|---|---|
| `trusts` | Lists CMBS trusts that filed loan data in the last 45 days | SEC EDGAR search | 1 min |
| `edgar` | Downloads each trust's latest loan file and one a year back to its first | SEC EDGAR | 30 min from scratch |
| `panel` | Keeps NYC properties and matches each address to its tax lot | NYC GeoSearch | 2 min from scratch |
| `city` | Pulls recorded deeds, building age and unit counts | ACRIS, PLUTO (NYC Open Data) | 3 min |
| `index` | Downloads every rental building sale and fits the price index | NYC Dept. of Finance sales, tax-bill stabilized counts | 1 min |
| `screen` | Lists candidate sales with buyer and seller names for AI screening | ACRIS parties | seconds |
| `owners` | Finds each building's owner and borrower from recorded deeds and mortgages | ACRIS | 3 min |
| `app` | Re-marks loans, tests the index on sold buildings, writes the app | all of the above | seconds |

## Refreshing the data
`python pipeline.py all` only rebuilds from what is already downloaded. To pull new data, run:
```
export SEC_CONTACT="Your Name you@school.edu"
python pipeline.py refresh
```
(Windows: `set SEC_CONTACT=Your Name you@school.edu`.) The SEC asks for a real name and email on each request.

A refresh:
1. Fetches the current list of CMBS trusts and downloads the loan file for every trust that has filed a newer one.
2. Re-reads the deed records for every building, including buildings in the prediction log whose loans have since paid off.
3. Re-downloads the city sales file and rebuilds the index, the owners and the page.
4. Prints what changed in the headline numbers since the last run.

It takes about 10 to 15 minutes and does not publish anything. Before you publish:
- Read the list of changes. A large jump usually means a bad download, not a real change.
- If the `screen` step reports deeds waiting for a verdict, screen them with the prompt below and run `python pipeline.py app`.
- Commit and push the `docs` and `data` folders. The public page updates a minute or two after the push.

Monthly is the right pace: the SEC loan files and the city sales file both update monthly. The rent-stabilized unit counts come from a public compilation that ends in 2024, and a refresh does not extend them.

## The AI sale screen
The test only counts deeds that look like real market sales. An AI model makes that call from the buyer and seller names, the price and the share transferred.
- `data/sale_candidates.csv` lists every candidate deed with its names and price.
- `data/sale_screen.csv` holds the verdicts: `market` or `exclude`, a sale group, a confidence level and a one-sentence reason.
- The `screen` step tells you how many candidates have no verdict yet. Unscreened deeds are left out of the test.

To screen new deeds in Claude Code, paste:
```
Run "python pipeline.py screen". For every row in data/sale_candidates.csv
that has no verdict in data/sale_screen.csv, judge whether it is a market
sale between unrelated parties. Exclude transfers between related companies,
partial interests, prices set by formula from the appraisal, and deeds that
look like a different property. Give sales that are one portfolio deal the
same sale_group. Append document_id, verdict, sale_group, confidence and a
one-sentence reason, then run "python pipeline.py app".
```
The verdicts are judgments, not facts. Spot-check them against the deed documents on ACRIS before relying on a result.

## Owner and borrower
The `owners` step reads ACRIS, the city's register of recorded documents, for each building's tax lot.
- **Owner:** the buyer named on the latest deed. If no deed turns up, the tool falls back to the owner on the city property record (PLUTO).
- **Borrower and lender:** the first and second parties on the largest mortgage or loan agreement recorded within 45 days of the loan's origination date, or 120 days if none is closer.
- Only company names are kept. Where a record names a private person, the name is left out.
- `data/owners.csv` holds every result with its ACRIS document ID and date, so each name can be checked.

## The prediction log
Each run saves today's re-marks to `data/predictions.csv`, one entry per loan per calendar month. Earlier entries are never changed, and the tool scores an entry when its building later sells.
- **Do not delete or edit `data/predictions.csv`.** It is your track record, and it starts on 2026-11-24.
- Back it up outside this folder, and send a copy to someone outside the team so the dates can be confirmed independently.

## The refinance gap
For each loan the tool estimates a new loan as the lower of 65% of the re-marked value, or what current NOI covers at 1.35 times debt service on a 30-year schedule. The rate is a slider in the tool, set to 6.5%. These settings live in the `refi` function in `app_template.html`. That file is the template for the whole page, both views.

## How the value is re-marked
Re-marked value = appraised value x (index today / index in the appraisal year).
The index is price per unit from city sales, held constant for neighborhood, building size and elevator or walk-up.
For buildings from before 1974 it moves with the share of units that are rent-stabilized, by borough. Newer buildings share one citywide index.
LTV is shown only for single-property whole loans, because a filing shows only one trust's piece of a split loan.

## Ranges, cap rates and the loan summary
Every re-mark is shown with a likely range. The range is the estimate plus or minus the median miss from the test on sold buildings (10% today), so half of the tested buildings sold inside it. Each loan that reports income also shows an implied cap rate twice: underwritten NOI over the appraised value, and current NOI over the re-marked value. Each open loan has two buttons, one that prints a one-page summary and one that copies the same summary as text. The summary is filled in from the loan's own figures; no AI model writes it.

## Housing violations
`python pipeline.py hpd` counts each building's housing code violations from the city housing agency's public records (NYC Open Data, dataset `wvxf-dwi5`): open ones by class, and those found in the last 12 months. The counts are saved in `data/hpd.csv`, shown on each loan and in the download, and refreshed by the monthly run. They are a condition signal only and do not enter the re-mark. A violation stays open until the owner certifies the repair, so some open items are already fixed.

We also checked the city's own "market value" for each building (Department of Finance, dataset `8y4t-faws`) as a possible second opinion on value, and left it out. For these buildings it runs at about a quarter of the appraised value, and its change since the appraisal year has almost no relation to the change in sale prices (correlation 0.06 across 206 loans appraised since 2021). It is a figure made for tax bills, not a price.

## Automatic monthly refresh
`.github/workflows/refresh.yml` runs `python pipeline.py refresh` on the 3rd of every month and publishes the result to the site. It can also be started by hand from the repository's Actions tab ("Monthly data refresh", then "Run workflow"). A full run takes about 15 minutes.

It needs one repository secret named `SEC_CONTACT`, holding a name and an email. The SEC asks automated tools to identify themselves, and the secret keeps that email out of the public code. Without it the run stops before it contacts the SEC.

What the monthly run updates: the loan files, the city sales and deeds, the price index, every re-mark, owners and borrowers, the map, and the prediction log. What it does not do: judge new deeds. A new deed on a listed building waits as "unscreened" and is left out of the test until someone adds a verdict for it to `data/sale_screen.csv`. If the number of loans, sales or properties moves by more than 15% in one month, the run fails and publishes nothing, and GitHub emails the repository owner.

## The map
The tool's map, "Where the risk is", draws every listed building from the latitude and longitude in the city property record (PLUTO). It has two views. The 3D view (MapLibre GL) shows one bar per building, where a taller bar is a higher LTV, all on one scale. The flat view (Leaflet) shows dots and is the fallback on devices without WebGL. Both use OpenStreetMap tiles, darkened in the browser, with no API key. A switch moves the map between the LTV in the filings and the re-marked LTV, the headline count above it changes with the switch, and tapping a building opens a card that links to the loan. The map follows the filters. Borough tags show the index change since 2019 for fully stabilized older buildings. Each loan also has its own link (`#loan-` plus the tax lot number), and the filtered list downloads as a CSV file.

## Re-mark your own loan
The tool has a calculator for a loan that is not in the list. It takes building age, borough, the share of units that are rent-stabilized, the appraisal year, the appraised value and the loan balance. It applies the same index and formula as the list, and reproduces all 280 listed re-marks to within 0.2%. Nothing typed into it leaves the browser.

## The demo video
The page plays `docs/demo.mp4`, with `docs/demo-poster.jpg` as its cover image. Both are plain files. The pipeline does not rebuild them, so if the numbers change after a refresh, the video has to be re-recorded.

## Outputs worth knowing
- `data/summary.json`: every headline number in the app
- `data/predictions.csv`: the dated log of re-marks
- `data/owners.csv`: owner, borrower and lender for each building, with document IDs
- `data/backtest_buildings.csv`: each sold building, its appraisal, the index estimate and the sale price
- `data/index.json`: the fitted index

## Known limits
- The test set is small. Check `data/summary.json` for the current count of buildings and sale events.
- Sale verdicts come from an AI reading of deed names and prices and are not verified against the deed documents. Address matches are not checked by hand.
- Stabilized unit counts come from a third-party compilation of city tax bills and end in 2024.
- The newer-building index is the weakest part of the model.
- The `trusts` and `edgar` steps were consolidated from the code that produced the cached data but were not re-run in this packaged form. If either fails, the cached data still lets every later step run.
