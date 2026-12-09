"""True Value Check pipeline. Run:  python pipeline.py all   (or one step name).
Every download is cached in data/, so a re-run only fetches what is missing."""
import sys, os, re, json, csv, glob, time, datetime, warnings, urllib.request, urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
import numpy as np, pandas as pd
warnings.filterwarnings("ignore")

# ---- settings -------------------------------------------------------------
CONTACT = os.environ.get("SEC_CONTACT", "")       # SEC asks for a name and email on every request
D = "data"; TODAY = datetime.date.today(); CUR = TODAY.year
FIRST_YEAR = 2017                                  # city sales and index start here
NYC_ZIP3 = ["100","101","102","103","104","111","112","113","114","116"]
BO = {"1":"MN","2":"BX","3":"BK","4":"QN","5":"QN"}
BN = {"MN":"Manhattan","BX":"Bronx","BK":"Brooklyn","QN":"Queens"}
OPEN = "https://data.cityofnewyork.us/resource/"

def get(u, raw=False, sec=False, tries=4):
    if sec and "@" not in CONTACT: sys.exit('This step contacts the SEC. Set your contact first, for example:  export SEC_CONTACT="Your Name you@school.edu"')
    h = {"User-Agent": CONTACT} if sec else {}
    for k in range(tries):
        try:
            r = urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=180).read()
            if sec: time.sleep(0.12)
            return r if raw else json.loads(r)
        except Exception as e:
            err = e; time.sleep(2 + 3*k)
    print("  failed:", u[:110], err); return None

def soql(res, where, sel, extra=""):
    out, off = [], 0
    while True:
        r = get("%s%s.json?$select=%s&$where=%s&$limit=50000&$offset=%d%s" % (OPEN, res, urllib.parse.quote(sel), urllib.parse.quote(where), off, extra))
        if r is None: return out
        out += r
        if len(r) < 50000: return out
        off += 50000

def chunks(x, n): return [x[i:i+n] for i in range(0, len(x), n)]
def pmap(f, items, workers=6):
    with ThreadPoolExecutor(workers) as ex: return list(ex.map(f, items))

# ---- 1. EDGAR: find CMBS trusts, download loan files ------------------------
F = ["cik","snap","loan_id","n_props","orig_date","maturity","structure","trust_bal","trust_pi","name","address","city","zip","ptype",
     "val_sec","val_sec_date","val_recent","val_recent_date","noi_sec","noi_recent","fin_start","fin_end","ds_recent","defeased"]
def tx(e, t):
    x = e.find(t); return x.text.strip() if x is not None and x.text else ""
def parse_xml(raw, cik, snap):
    root = ET.fromstring(re.sub(r' xmlns="[^"]+"', "", raw.decode("utf-8", "ignore"), count=1)); rows = []
    for a in root.findall("assets"):
        ps = a.findall("property")
        for p in ps:
            if tx(p, "propertyState") != "NY": continue
            rows.append([cik, snap, tx(a,"assetNumber"), len(ps), tx(a,"originationDate"), tx(a,"maturityDate"), tx(a,"loanStructureCode"),
                tx(a,"reportPeriodEndScheduledLoanBalanceAmount"), tx(a,"totalScheduledPrincipalInterestDueAmount"),
                tx(p,"propertyName"), tx(p,"propertyAddress"), tx(p,"propertyCity"), tx(p,"propertyZip")[:5], tx(p,"propertyTypeCode"),
                tx(p,"valuationSecuritizationAmount"), tx(p,"valuationSecuritizationDate"), tx(p,"mostRecentValuationAmount"), tx(p,"mostRecentValuationDate"),
                tx(p,"netOperatingIncomeSecuritizationAmount"), tx(p,"mostRecentNetOperatingIncomeAmount"),
                tx(p,"mostRecentFinancialsStartDate"), tx(p,"mostRecentFinancialsEndDate"), tx(p,"mostRecentDebtServiceAmount"), tx(p,"DefeasedStatusCode")])
    return rows

def step_trusts():
    """List every CMBS trust that filed loan-level data (Form ABS-EE) in the last 45 days."""
    out = D + "/trusts.json"
    if os.path.exists(out): return print("trusts: cached")
    start = (TODAY - datetime.timedelta(days=45)).isoformat(); latest = {}
    for q in ['"mortgage trust"', '"commercial mortgage"']:
        frm = 0
        while True:
            d = get("https://efts.sec.gov/LATEST/search-index?q=%s&forms=ABS-EE&dateRange=custom&startdt=%s&enddt=%s&from=%d" % (urllib.parse.quote(q), start, TODAY.isoformat(), frm), sec=True)
            hs = d["hits"]["hits"] if d else []
            if not hs: break
            for h in hs:
                s = h["_source"]; cik = s["ciks"][0]
                if cik not in latest or s["file_date"] > latest[cik][1]: latest[cik] = (s["adsh"], s["file_date"], s["display_names"][0])
            frm += len(hs)
            if frm >= min(d["hits"]["total"]["value"], 3000): break
    json.dump(latest, open(out, "w")); print("trusts:", len(latest))

def loan_file(cik, adsh):
    base = "https://www.sec.gov/Archives/edgar/data/%d/%s/" % (int(cik), adsh.replace("-", ""))
    idx = get(base + "index.json", sec=True)
    f = [i["name"] for i in idx["directory"]["item"] if "102" in i["name"] and i["name"].endswith(".xml")] if idx else []
    return get(base + f[0], raw=True, sec=True) if f else None

def step_edgar():
    """Download each trust's latest loan file plus one file a year back to its first filing. Slow on a first run (about 30 minutes)."""
    trusts = json.load(open(D + "/trusts.json")); os.makedirs(D + "/latest", exist_ok=True); os.makedirs(D + "/hist", exist_ok=True)
    hf = D + "/latest_index.json"; have = json.load(open(hf)) if os.path.exists(hf) else {}     # which filing each saved loan file came from
    for f in glob.glob(D + "/latest/*.xml"):                                                     # a trust that no longer files drops out
        if os.path.basename(f)[:-4] not in trusts: os.remove(f)
    def work(cik):
        lf = "%s/latest/%s.xml" % (D, cik)
        if not os.path.exists(lf) or have.get(cik) != trusts[cik][0]:        # missing, or the trust has filed a newer loan file
            raw = loan_file(cik, trusts[cik][0])
            if raw and b"absee/cmbs" in raw[:600]: open(lf, "wb").write(raw); have[cik] = trusts[cik][0]
        done = "%s/hist/%s.done" % (D, cik)
        if os.path.exists(done) or not os.path.exists(lf): return
        s = get("https://data.sec.gov/submissions/CIK%010d.json" % int(cik), sec=True)
        if not s: return
        fl = []
        def add(r): fl.extend((d, a) for f, d, a in zip(r["form"], r["filingDate"], r["accessionNumber"]) if f == "ABS-EE")
        add(s["filings"]["recent"])
        for x in s["filings"].get("files", []):
            o = get("https://data.sec.gov/submissions/" + x["name"], sec=True)
            if o: add(o)
        fl.sort(); sel = {fl[0]} if fl else set()
        byyear = {d[:4]: (d, a) for d, a in fl if d[5:7] == "12"}; sel |= set(byyear.values()); rows = []
        for d, a in sorted(sel):
            raw = loan_file(cik, a)
            if raw:
                try: rows += parse_xml(raw, cik, d)
                except Exception: pass
        w = csv.writer(open("%s/hist/%s.csv" % (D, cik), "w", newline="")); w.writerow(F); w.writerows(rows); open(done, "w").close()
    pmap(work, list(trusts), 8)
    json.dump({k: v for k, v in have.items() if k in trusts}, open(hf, "w"))
    print("edgar: %d latest files, %d trust histories" % (len(glob.glob(D + "/latest/*.xml")), len(glob.glob(D + "/hist/*.done"))))

# ---- 2. Build the property panel and match addresses to tax lots -----------
def clean_addr(a, z):
    a = str(a).split("&")[0].split(";")[0].split(" and ")[0].split(",")[0].strip()
    if z[:3] not in ("111","113","114","116"): a = re.sub(r"^(\d+)\s*[-–]\s*\d+\s", r"\1 ", a)   # keep Queens hyphenated numbers
    return a

def step_panel():
    """Combine all filings, keep NYC properties, match each address to its borough-block-lot (BBL)."""
    trusts = json.load(open(D + "/trusts.json")); rows = []
    for f in glob.glob(D + "/latest/*.xml"):
        cik = os.path.basename(f)[:-4]
        try: rows += [r + [True] for r in parse_xml(open(f, "rb").read(), cik, trusts[cik][1])]
        except Exception: pass
    P = pd.DataFrame(rows, columns=F + ["cur"])
    H = [pd.read_csv(f, dtype=str) for f in glob.glob(D + "/hist/*.csv")]
    if H: h = pd.concat(H, ignore_index=True); h["cur"] = False; P = pd.concat([h[F + ["cur"]], P.astype({c: str for c in F})], ignore_index=True)
    P["zip"] = P.zip.fillna(""); P = P[P.zip.str[:3].isin(NYC_ZIP3) | P.zip.isin(["11004","11005"])].copy()
    P["addr_clean"] = [clean_addr(a, z) for a, z in zip(P.address, P.zip)]
    cf = D + "/geocode_cache.csv"
    g = pd.read_csv(cf, dtype=str) if os.path.exists(cf) else pd.DataFrame(columns=["addr_clean","zip","bbl","g_hn"])
    todo = sorted(set(zip(P.addr_clean, P.zip)) - set(zip(g.addr_clean, g.zip)))
    def geo(k):
        a, z = k; r = get("https://geosearch.planninglabs.nyc/v2/search?size=1&text=" + urllib.parse.quote("%s, NY %s" % (a, z)), tries=3)
        p = r["features"][0]["properties"] if r and r.get("features") else {}
        return dict(addr_clean=a, zip=z, bbl=p.get("addendum", {}).get("pad", {}).get("bbl", ""), g_hn=p.get("housenumber", ""))
    if todo: g = pd.concat([g, pd.DataFrame(pmap(geo, todo, 8))], ignore_index=True); g[["addr_clean","zip","bbl","g_hn"]].to_csv(cf, index=False)
    hn = g.addr_clean.str.extract(r"^([\d-]+)")[0]
    good = g[(g.bbl.fillna("") != "") & (g.g_hn.fillna("").str.replace(" ", "") == hn)]        # accept only matches on the same house number
    P = P.merge(good[["addr_clean","zip","bbl"]].drop_duplicates(["addr_clean","zip"]), on=["addr_clean","zip"])
    for c in ["val_sec","val_recent","noi_sec","noi_recent","trust_bal","trust_pi","ds_recent","n_props"]: P[c] = pd.to_numeric(P[c], errors="coerce")
    for c in ["val_sec_date","val_recent_date","orig_date","fin_start","fin_end"]: P[c] = pd.to_datetime(P[c], format="%m-%d-%Y", errors="coerce")
    P["snap"] = pd.to_datetime(P.snap); P = P[P.ptype != "CH"]                                  # CH = co-op loans, no rental income
    P["val_last"] = P.val_recent.fillna(P.val_sec); P["val_last_date"] = P.val_recent_date.fillna(P.val_sec_date)
    # Servicers report NOI either year-to-date or annualised. Compare reported debt service with the loan payment to tell which.
    months = ((P.fin_end - P.fin_start).dt.days / 30.4).round(); r = P.ds_recent / (P.trust_pi * 12)
    wl = (P.structure == "WL") & (P.n_props == 1) & (P.trust_pi > 0) & (P.ds_recent > 0); ok = wl & (months < 11) & (P.noi_recent > 0)
    P["noi_ann"] = np.where((months >= 11) & (P.noi_recent > 0), P.noi_recent, np.nan)
    P.loc[ok & ((r - months/12).abs() < 0.06), "noi_ann"] = P.noi_recent * 12 / months
    P.loc[ok & ((r - 1).abs() < 0.06), "noi_ann"] = P.noi_recent
    P.to_pickle(D + "/panel.pkl"); print("panel: %d rows, %d properties, %d multifamily" % (len(P), P.bbl.nunique(), P[P.ptype == "MF"].bbl.nunique()))

# ---- 3. ACRIS deeds and PLUTO building facts --------------------------------
def step_city():
    """Pull recorded deeds (ACRIS) and building age and unit count (PLUTO) for every matched tax lot."""
    P = pd.read_pickle(D + "/panel.pkl"); bbls = set(P.bbl)
    if os.path.exists(D + "/predictions.csv"): bbls |= set(pd.read_csv(D + "/predictions.csv", dtype=str).bbl)   # keep watching logged buildings after their loan pays off
    bbls = sorted(bbls)
    lf, df, bf = D + "/acris_legals.csv", D + "/acris_deeds.csv", D + "/acris_bbls_done.txt"
    done = set(open(bf).read().split()) if os.path.exists(bf) else set(); todo = [b for b in bbls if b not in done]
    if todo:
        def legals(c): return soql("8h5j-fqxa", " OR ".join("(borough=%s AND block=%d AND lot=%d)" % (b[0], int(b[1:6]), int(b[6:])) for b in c), "document_id,borough,block,lot")
        L = pd.DataFrame([r for x in pmap(legals, chunks(todo, 25)) for r in x])
        L["bbl"] = L.borough + L.block.astype(int).map("{:05d}".format) + L.lot.astype(int).map("{:04d}".format)
        ids = sorted(set(L.document_id)); inl = lambda c: ",".join("'%s'" % i for i in c)
        M = pd.DataFrame([r for x in pmap(lambda c: soql("bnx9-e6tj", "doc_type in('DEED','DEEDO') AND document_amt>100000 AND document_id in(%s)" % inl(c), "document_id,document_date,document_amt,percent_trans"), chunks(ids, 150)) for r in x])
        C = pd.DataFrame([r for x in pmap(lambda c: soql("8h5j-fqxa", "document_id in(%s)" % inl(c), "document_id,count(*) as n", "&$group=document_id"), chunks(sorted(set(M.document_id)), 150)) for r in x])
        Dd = M.merge(C, on="document_id").merge(L[["document_id","bbl"]].drop_duplicates(), on="document_id")
        Dd = Dd.rename(columns={"document_date": "date", "document_amt": "amt"})[["document_id","bbl","date","amt","percent_trans","n"]]
        if os.path.exists(df): Dd = pd.concat([pd.read_csv(df, dtype=str)[Dd.columns], Dd.astype(str)], ignore_index=True)
        Dd.to_csv(df, index=False); open(bf, "a").write("\n".join(todo) + "\n")
    mf = sorted(set(P[P.ptype == "MF"].bbl))
    pl = pd.DataFrame([r for x in pmap(lambda c: soql("64uk-42ks", "bbl in(%s)" % ",".join(c), "bbl,yearbuilt,unitsres,ownername,latitude,longitude"), chunks(mf, 100)) for r in x])
    pl["bbl"] = pl.bbl.astype(float).astype("int64").astype(str); pl.drop_duplicates("bbl").to_csv(D + "/pluto_mf.csv", index=False)
    print("city: %d deed rows, %d multifamily lots in PLUTO" % (len(pd.read_csv(df)), len(pl)))

# ---- 4. Price index from city sales and stabilized unit counts --------------
def load_rs():
    for f, u in [("rs_v2.csv", "https://s3.amazonaws.com/justfix-data/rentstab_counts_from_doffer_2024.csv"), ("rs_sum.csv", "https://taxbillsnyc.s3.amazonaws.com/changes-summary.csv")]:
        if not os.path.exists(D + "/" + f): open(D + "/" + f, "wb").write(get(u, raw=True))
    v = pd.read_csv(D + "/rs_v2.csv", dtype={"ucbbl": str}); v = v[["ucbbl"] + [c for c in v.columns if re.fullmatch(r"uc\d{4}", c)]]
    s7 = pd.read_csv(D + "/rs_sum.csv", dtype={"ucbbl": str}, usecols=["ucbbl","unitsstab2017"]).rename(columns={"unitsstab2017": "uc2017"})
    rs = v.merge(s7, on="ucbbl", how="outer").drop_duplicates("ucbbl").set_index("ucbbl")
    rs = rs[sorted(rs.columns)].apply(pd.to_numeric, errors="coerce").ffill(axis=1).bfill(axis=1)   # fill a missing year from its neighbours
    return rs, max(int(c[2:]) for c in rs.columns)
def stab_units(rs, last, bbl, yr):
    try: return rs.at[bbl, "uc%d" % min(max(int(yr), 2017), last)]
    except KeyError: return 0.0                     # no count on the tax bill: treated as market-rate

def step_index():
    """Download every rental building sale, attach stabilized unit counts, fit the price-per-unit index."""
    sel = "borough,block,lot,neighborhood,building_class_at_time_of,residential_units,year_built,sale_price,sale_date"
    w = "building_class_category like '07 RENTALS%' OR building_class_category like '08 RENTALS%'"
    s = pd.concat([pd.DataFrame(soql(r, w, sel)) for r in ("w2pb-icbu", "usep-8jbt")], ignore_index=True)   # annual files + rolling last 12 months
    for c in ["residential_units","year_built","sale_price"]: s[c] = pd.to_numeric(s[c].astype(str).str.replace(",", ""), errors="coerce")
    s["date"] = pd.to_datetime(s.sale_date); s["bbl"] = s.borough + s.block.astype(int).map("{:05d}".format) + s.lot.astype(int).map("{:04d}".format)
    s = s.drop_duplicates(["bbl","date","sale_price"]); s["cls"] = s.building_class_at_time_of.fillna("")
    s = s[s.cls.str[0].isin(["C","D"]) & ~s.cls.isin(["C6","C8","D0","D4","CM","DC","CC"])]         # rentals only, no co-ops or condos
    s = s[(s.residential_units >= 6) & (s.sale_price >= 500000) & (s.year_built >= 1800)]
    s["ppu"] = s.sale_price / s.residential_units; s = s[s.ppu.between(40000, 2500000)]
    s = s[s.groupby(["date","sale_price"]).bbl.transform("nunique") == 1]                           # drop portfolio deeds (one price on many lots)
    s["yr"] = s.date.dt.year; s = s[s.yr.between(FIRST_YEAR, CUR)]
    rs, last = load_rs()
    s["share"] = (pd.Series([stab_units(rs, last, b, y) for b, y in zip(s.bbl, s.yr)], index=s.index).fillna(0) / s.residential_units).clip(0, 1)
    s["new"] = (s.year_built >= 1974).astype(float); s["ls"] = s.share * (1 - s.new); s["bo"] = s.borough.map(BO)
    # log(price per unit) = neighbourhood + elevator + size + year + year x borough + year x stabilized share (older buildings) + year x newer building
    nb = s.neighborhood.where(s.groupby("neighborhood").neighborhood.transform("size") >= 15, "OTHER")
    X = pd.get_dummies(s.borough + "|" + nb, prefix="n", drop_first=True, dtype=float)
    X["elev"] = (s.cls.str[0] == "D").astype(float); X["lu"] = np.log(s.residential_units); X["ls"] = s.ls; X["new"] = s.new; X["c"] = 1.0
    years = [y for y in range(FIRST_YEAR, CUR + 1) if y != 2019]                                    # 2019 is the base year
    for y in years:
        d = (s.yr == y).astype(float); X["y%d" % y] = d; X["ys%d" % y] = d * s.ls; X["yn%d" % y] = d * s.new
        for b in ["BX","BK","QN"]: X["yb%d%s" % (y, b)] = d * (s.bo == b) * (1 - s.new)
    co = dict(zip(X.columns, np.linalg.lstsq(X.values, np.log(s.ppu).values, rcond=None)[0]))
    yn = {y: (co["yn%d" % y] + co["y%d" % y] if y != 2019 else 0.0) for y in range(FIRST_YEAR, CUR + 1)}
    yns = {y: (yn.get(y-1, yn[y]) + 2*yn[y] + yn.get(y+1, yn[y])) / 4 for y in yn}                  # smooth the newer-building series: few sales
    json.dump(dict(co={k: v for k, v in co.items() if k[0] == "y"}, yns={str(k): v for k, v in yns.items()}, n_sales=len(s), rs_last=last), open(D + "/index.json", "w"))
    print("index: fitted on %d sales, stabilized counts through %d" % (len(s), last))

class Index:
    def __init__(self):
        J = json.load(open(D + "/index.json")); self.co = J["co"]; self.yns = {int(k): v for k, v in J["yns"].items()}; self.n = J["n_sales"]
    def log(self, bo, share, new, y):
        y = min(max(int(y), FIRST_YEAR), CUR)
        if new: return self.yns[y]
        return 0.0 if y == 2019 else self.co["y%d" % y] + self.co["ys%d" % y] * share + (self.co["yb%d%s" % (y, bo)] if bo != "MN" else 0.0)
    def ratio(self, bo, share, new, y0, y1): return float(np.exp(self.log(bo, share, new, y1) - self.log(bo, share, new, y0)))

# ---- 4b. Candidate sales for the test, with buyer and seller names ---------
def mf_panel():
    P = pd.read_pickle(D + "/panel.pkl")
    pl = pd.read_csv(D + "/pluto_mf.csv", dtype=str); pl["yb"] = pd.to_numeric(pl.yearbuilt, errors="coerce"); pl["ur"] = pd.to_numeric(pl.unitsres, errors="coerce")
    pl["owner"] = pl.ownername if "ownername" in pl.columns else ""
    M = P[P.ptype == "MF"].merge(pl[["bbl","yb","ur","owner"]], on="bbl"); M = M[(M.ur > 0) & (M.yb > 1800) & (M.val_last > 0) & M.val_last_date.notna()].copy()
    M["bo"] = M.bbl.str[0].map(BO); M["new"] = M.yb >= 1974
    return M

def step_screen():
    """List every deed on a CMBS apartment building more than a year after its appraisal, with buyer and seller names, for AI screening."""
    M = mf_panel(); Dd = pd.read_csv(D + "/acris_deeds.csv", dtype=str).drop_duplicates(["bbl","document_id"])
    Dd["amt"] = Dd.amt.astype(float); Dd["date"] = pd.to_datetime(Dd.date, errors="coerce")
    x = M.merge(Dd[["bbl","document_id","date","amt","percent_trans","n"]], on="bbl"); x = x[(x.snap <= x.date) & (x.date > x.orig_date)]
    x = x.sort_values("snap").drop_duplicates(["bbl","document_id"], keep="last")           # the last filing before the sale
    x = x[((x.date - x.snap).dt.days <= 550) & ((x.date - x.val_last_date).dt.days > 365)]
    ids = sorted(set(x.document_id))
    pr = pd.DataFrame([r for c in chunks(ids, 100) for r in soql("636b-3b5g", "document_id in(%s)" % ",".join("'%s'" % i for i in c), "document_id,party_type,name")])
    names = lambda t: pr[pr.party_type == t].groupby("document_id").name.apply(lambda s: " ; ".join(sorted(set(s))[:4]))
    x["seller"] = x.document_id.map(names("1")); x["buyer"] = x.document_id.map(names("2")); x["price_to_appraisal"] = (x.amt / x.val_last).round(2)
    x.sort_values(["date","document_id"]).to_pickle(D + "/sale_candidates.pkl")
    cols = ["document_id","name","address","date","amt","val_last","val_last_date","price_to_appraisal","percent_trans","n","seller","buyer"]
    x.sort_values(["date","document_id"])[cols].rename(columns={"n": "lots_in_deed", "val_last": "appraised_value", "val_last_date": "appraisal_date"}).to_csv(D + "/sale_candidates.csv", index=False)
    sf = D + "/sale_screen.csv"; have = set(pd.read_csv(sf, dtype=str).document_id) if os.path.exists(sf) else set()
    print("screen: %d candidate sales, %d already screened, %d waiting for a verdict in data/sale_screen.csv" % (len(ids), len(set(ids) & have), len(set(ids) - have)))

# ---- 4c. The dated prediction log --------------------------------------------
def prediction_log(d, loans):
    """Append today's re-marks to data/predictions.csv (one entry per loan per calendar month; earlier entries are never changed),
    then score every logged loan whose building has sold since its first entry."""
    import hashlib
    f = D + "/predictions.csv"; cols = ["log_date","bbl","name","address","appraised","appraisal_date","remarked","balance"]
    old = pd.read_csv(f, dtype=str) if os.path.exists(f) else pd.DataFrame(columns=cols)
    month = TODAY.isoformat()[:7]; have = set(old[old.log_date.str[:7] == month].bbl)
    new = pd.DataFrame([[TODAY.isoformat(), l["id"], l["n"], l["a"], l["v"], l["vd"], round(l["v"] * l["r"]), l["b"]] for l in loans if l["id"] not in have], columns=cols)
    log = pd.concat([old, new.astype(str)], ignore_index=True) if len(new) else old
    log.to_csv(f, index=False)
    first = log.sort_values("log_date").drop_duplicates("bbl")
    fm = first.set_index("bbl")
    for l in loans:
        if l["id"] in fm.index: l["lg"] = int(float(fm.at[l["id"], "remarked"])); l["ld"] = fm.at[l["id"], "log_date"]
    scored = []
    if os.path.exists(D + "/acris_deeds.csv"):
        Dd = pd.read_csv(D + "/acris_deeds.csv", dtype=str).drop_duplicates(["bbl","document_id"])
        sc = pd.read_csv(D + "/sale_screen.csv", dtype=str).set_index("document_id").verdict.to_dict() if os.path.exists(D + "/sale_screen.csv") else {}
        j = first.merge(Dd, on="bbl"); j = j[pd.to_datetime(j.date, errors="coerce") > pd.to_datetime(j.log_date)]
        for r in j.itertuples():
            v = sc.get(r.document_id, "unscreened"); amt = float(r.amt); est = float(r.remarked)
            scored.append(dict(nm=r.name, ld=r.log_date, sd=str(r.date)[:10], est=round(est), sale=round(amt), miss=round(est / amt - 1, 3), v=v))
    info = dict(n=int(first.bbl.nunique()), entries=len(log), first=str(log.log_date.min()), last=str(log.log_date.max()),
                hash=hashlib.sha256(open(f, "rb").read()).hexdigest()[:16])
    return info, scored

# ---- 4d. Owner and borrower from recorded deeds and mortgages -----------------
ENTITY = re.compile(r"\b(LLC|L\.L\.C|INC|CORP|CO|COMPANY|LP|L\.P|LLP|LTD|ASSOC|ASSOCIATES|REALTY|HOLDINGS?|PARTNERS?|PROPERTIES|TRUST|HDFC|FUND|GROUP|MANAGEMENT|MGMT|OWNERS?|EQUITIES|ESTATES?|APARTMENTS|HOUSING|DEVELOPMENT|CAPITAL|VENTURES?|ENTERPRISES|BANK|N\.?A|ASSOCIATION|MORTGAGE|FINANCE|FUNDING|LENDING|SECURITIES|SERVICES|SYSTEMS|REGISTRATION)\b", re.I)
def company_names(names):
    """Keep company names only. City records sometimes name a private person, and the tool does not publish those."""
    out = sorted({n.strip() for n in names if isinstance(n, str) and ENTITY.search(n)})
    return " ; ".join(out[:3]) if out else ""

# ---- 4d. Housing code violations (a condition signal, not part of the re-mark) ----
def step_hpd():
    """Count each listed building's housing code violations from the city housing agency (HPD): open ones by class, and those found in the last 12 months."""
    f = D + "/hpd.csv"
    if os.path.exists(f): print("hpd: using the saved counts"); return
    M = mf_panel(); ids = sorted(set(M.bbl)); since = (TODAY - datetime.timedelta(days=365)).isoformat()
    inl = lambda c: ",".join("'%s'" % i for i in c); rows = {i: dict(bbl=i, open_a=0, open_b=0, open_c=0, open_other=0, new_12m=0, ever=0) for i in ids}
    for c in chunks(ids, 70):
        for r in soql("wvxf-dwi5", "bbl in(%s)" % inl(c), "bbl,class,violationstatus,count(*) as n", "&$group=bbl,class,violationstatus"):
            n = int(r["n"]); rows[r["bbl"]]["ever"] += n
            if r.get("violationstatus") == "Open": rows[r["bbl"]]["open_" + ({"A": "a", "B": "b", "C": "c"}.get(r.get("class"), "other"))] += n
        for r in soql("wvxf-dwi5", "bbl in(%s) and inspectiondate>'%sT00:00:00'" % (inl(c), since), "bbl,count(*) as n", "&$group=bbl"): rows[r["bbl"]]["new_12m"] += int(r["n"])
    pd.DataFrame(list(rows.values())).to_csv(f, index=False); print("hpd: %d buildings, %d with an open violation" % (len(rows), sum(1 for r in rows.values() if r["open_a"] + r["open_b"] + r["open_c"] + r["open_other"])))

def step_owners():
    """For each current apartment loan, find the owner on the latest recorded deed and the borrower on the mortgage recorded at origination."""
    M = mf_panel(); c = M[M.cur].sort_values("fin_end", ascending=False).drop_duplicates(["bbl","orig_date"])[["bbl","orig_date","name"]]
    bbls = sorted(set(c.bbl)); inl = lambda x: ",".join("'%s'" % i for i in x)
    def legals(ch): return soql("8h5j-fqxa", " OR ".join("(borough=%s AND block=%d AND lot=%d)" % (b[0], int(b[1:6]), int(b[6:])) for b in ch), "document_id,borough,block,lot")
    L = pd.DataFrame([r for x in pmap(legals, chunks(bbls, 25)) for r in x])
    L["bbl"] = L.borough + L.block.astype(int).map("{:05d}".format) + L.lot.astype(int).map("{:04d}".format)
    ids = sorted(set(L.document_id))
    Md = pd.DataFrame([r for x in pmap(lambda ch: soql("bnx9-e6tj", "doc_type in('DEED','DEEDO','MTGE','AGMT') AND document_id in(%s)" % inl(ch), "document_id,doc_type,document_date,document_amt"), chunks(ids, 150)) for r in x])
    Md["date"] = pd.to_datetime(Md.document_date, errors="coerce"); Md["amt"] = pd.to_numeric(Md.document_amt, errors="coerce").fillna(0)
    J = L[["document_id","bbl"]].drop_duplicates().merge(Md, on="document_id")
    rows = []
    for r in c.itertuples():
        d = J[J.bbl == r.bbl]; deeds = d[d.doc_type.isin(["DEED","DEEDO"]) & d.date.notna()].sort_values("date")
        od = deeds.iloc[-1] if len(deeds) else None
        m = d[d.doc_type.isin(["MTGE","AGMT"]) & d.date.notna()]
        md = None                                                   # the largest mortgage or agreement recorded within 45 days of origination, else within 120
        for win in (45, 120):
            mm = m[(m.date - r.orig_date).abs().dt.days <= win].sort_values("amt") if r.orig_date == r.orig_date else m.iloc[0:0]
            if len(mm): md = mm.iloc[-1]; break
        rows.append(dict(bbl=r.bbl, orig_date=str(r.orig_date)[:10], owner_doc=(od.document_id if od is not None else ""), owner_date=(str(od.date)[:10] if od is not None else ""),
                         mtg_doc=(md.document_id if md is not None else ""), mtg_date=(str(md.date)[:10] if md is not None else ""), mtg_type=(md.doc_type if md is not None else ""), mtg_amt=(float(md.amt) if md is not None else 0)))
    O = pd.DataFrame(rows); need = sorted(set(O.owner_doc) | set(O.mtg_doc) - {""}); need = [x for x in need if x]
    Pr = pd.DataFrame([r for x in pmap(lambda ch: soql("636b-3b5g", "document_id in(%s)" % inl(ch), "document_id,party_type,name"), chunks(need, 100)) for r in x])
    by = lambda doc, t: company_names(Pr[(Pr.document_id == doc) & (Pr.party_type == t)].name.tolist()) if doc else ""
    O["owner"] = [by(d, "2") for d in O.owner_doc]            # buyer on the latest deed
    O["borrower"] = [by(d, "1") for d in O.mtg_doc]           # party 1 on a mortgage is the borrower
    O["lender"] = [by(d, "2") for d in O.mtg_doc]             # party 2 is the lender
    import difflib
    key = lambda s: re.sub(r"[^A-Z0-9]", "", str(s).upper().replace("L.L.C", "LLC"))
    close = lambda a, b: any(difflib.SequenceMatcher(None, key(i), key(j)).ratio() >= 0.9 for i in a.split(" ; ") for j in b.split(" ; "))   # allows "HOLDING" vs "HOLDINGS"
    O["same"] = [bool(a) and bool(b) and close(a, b) for a, b in zip(O.owner, O.borrower)]
    O.to_csv(D + "/owners.csv", index=False)
    print("owners: %d loans | owner found %d | borrower found %d | owner and borrower match %d" % (len(O), (O.owner != "").sum(), (O.borrower != "").sum(), O.same.sum()))

# ---- 5. Re-mark loans, test on sold buildings, write the app ---------------
def step_app():
    """Re-mark every current multifamily loan, test the index on sold buildings, write docs/index.html and docs/loans.json."""
    M = mf_panel(); I = Index(); rs, last = load_rs(); trusts = json.load(open(D + "/trusts.json"))
    tc = lambda x: re.sub(r"(?<=\d)(St|Nd|Rd|Th)\b", lambda m: m.group(1).lower(), str(x).title() if str(x).isupper() else str(x))
    # current loans
    c = M[M.cur].sort_values("fin_end", ascending=False).drop_duplicates(["bbl","orig_date"]).copy()
    c["su"] = [stab_units(rs, last, b, last) for b in c.bbl]; c["su"] = c.su.fillna(0); c["share"] = (c.su / c.ur).clip(0, 1)
    c["r"] = [I.ratio(b, 0 if n else s, n, d.year, CUR) for b, s, n, d in zip(c.bo, c.share, c.new, c.val_last_date)]
    c["cl"] = np.where(c.new, "Built 1974 or later", np.where(c.share >= .75, "Older, mostly stabilized", np.where(c.share >= .1, "Older, mixed", "Older, mostly market-rate")))
    c["age"] = (pd.Timestamp(TODAY) - c.val_last_date).dt.days / 365.25
    c["i0"] = [100 * I.ratio(b, 0 if n else s, n, 2019, d.year) for b, s, n, d in zip(c.bo, c.share, c.new, c.val_last_date)]   # index in the appraisal year
    c["i1"] = [100 * I.ratio(b, 0 if n else s, n, 2019, CUR) for b, s, n in zip(c.bo, c.share, c.new)]                          # index today
    # show an owner name only when it is a company: city records sometimes list a private person
    ent = re.compile(r"\b(LLC|L\.L\.C|INC|CORP|CO|COMPANY|LP|L\.P|LLP|LTD|ASSOC|ASSOCIATES|REALTY|HOLDINGS?|PARTNERS?|PROPERTIES|TRUST|HDFC|FUND|GROUP|MANAGEMENT|MGMT|OWNERS?|EQUITIES|ESTATES?|APARTMENTS|HOUSING|DEVELOPMENT|CAPITAL|VENTURES?|ENTERPRISES)\b", re.I)
    c["ow"] = [o.strip() if isinstance(o, str) and ent.search(o) else None for o in c.owner]
    d = c[(c.structure == "WL") & (c.n_props == 1) & (c.trust_bal > 0) & (c.defeased != "F")].copy()     # whole loans on one property: balance is complete
    d["rep"] = d.trust_bal / d.val_last; d = d[d.rep.between(0.1, 1.5)]; d["re"] = d.rep / d.r
    d["mat"] = pd.to_datetime(d.maturity, format="%m-%d-%Y", errors="coerce")
    num = lambda v: round(v) if v == v and v > 0 else None
    loans = [dict(n=tc(x.name_), a=tc(x.address), z=x.zip, bo=BN[x.bo], cl=x.cl, su=int(x.su), u=int(x.ur), tr=trusts[x.cik][2].split("(")[0].strip(), b=round(x.trust_bal),
                  v=round(x.val_last), vd=x.val_last_date.strftime("%Y-%m"), vy=int(x.val_last_date.year), age=round(x.age, 1), r=round(x.r, 4), yb=int(x.yb), ns=num(x.noi_sec), na=num(x.noi_ann),
                  id=x.bbl, m=(x.mat.strftime("%Y-%m") if x.mat == x.mat else None), i0=round(x.i0, 1), i1=round(x.i1, 1), ow=(x.ow if isinstance(x.ow, str) else None))
             for x in d.rename(columns={"name": "name_"}).itertuples()]
    xy = pd.read_csv(D + "/pluto_mf.csv", dtype=str).drop_duplicates("bbl").set_index("bbl")       # map position of each tax lot
    for l in loans:
        try: l["la"], l["lo"] = round(float(xy.at[l["id"], "latitude"]), 5), round(float(xy.at[l["id"], "longitude"]), 5)
        except (KeyError, ValueError, TypeError): l["la"] = l["lo"] = None
        if l["la"] != l["la"] or l["lo"] != l["lo"]: l["la"] = l["lo"] = None
    hp = pd.read_csv(D + "/hpd.csv", dtype=str).set_index("bbl").to_dict("index") if os.path.exists(D + "/hpd.csv") else {}   # open violations, class C, new in 12 months
    for l in loans:
        h = hp.get(l["id"]); l["ho"], l["hc"], l["hn"] = (int(h["open_a"]) + int(h["open_b"]) + int(h["open_c"]) + int(h["open_other"]), int(h["open_c"]), int(h["new_12m"])) if h else (None, None, None)
    own = {}
    if os.path.exists(D + "/owners.csv"):
        own = pd.read_csv(D + "/owners.csv", dtype=str).fillna("").drop_duplicates("bbl").set_index("bbl").to_dict("index")
    for l in loans:
        o = own.get(l["id"], {}); pluto = l.pop("ow", None)
        l["on"] = o.get("owner") or pluto or None                                   # owner: latest deed, else the city property record
        l["os"] = "deed" if o.get("owner") else ("pluto" if pluto else None)
        l["od"] = o.get("owner_doc") or None; l["odt"] = o.get("owner_date") or None
        l["br"] = o.get("borrower") or None; l["le"] = o.get("lender") or None
        l["md"] = o.get("mtg_doc") or None; l["mdt"] = o.get("mtg_date") or None
        l["sm"] = (o.get("same") == "True")
        l["sold"] = bool(l["br"] and l["os"] == "deed" and not l["sm"] and l["odt"] and l["mdt"] and l["odt"] > l["mdt"])
    log, scored = prediction_log(d, loans)
    # test: candidate sales that the AI screen judged to be market sales (falls back to a simple rule if no screen exists)
    x = pd.read_pickle(D + "/sale_candidates.pkl"); sf = D + "/sale_screen.csv"; excluded = []
    if os.path.exists(sf):
        x = x.merge(pd.read_csv(sf, dtype=str), on="document_id", how="left"); x["verdict"] = x.verdict.fillna("unscreened")
        ex = x[x.verdict != "market"]
        excluded = [dict(d=r.date.strftime("%Y-%m"), nm=tc(r.name_), pr=round(r.amt), ra=round(r.amt / r.val_last, 2), why=(r.reason if r.reason == r.reason else "Not yet screened.")) for r in ex.rename(columns={"name": "name_"}).itertuples()]
        b = x[x.verdict == "market"].sort_values("date").drop_duplicates("bbl", keep="last").copy(); b["ev"] = b.sale_group
    else:
        b = x[(x.n.astype(float) == 1) & (pd.to_numeric(x.percent_trans, errors="coerce") >= 99) & (x.amt / x.val_last).between(0.25, 2.5)].sort_values("date").drop_duplicates("bbl", keep="last").copy()
        b["ev"] = b.date.dt.strftime("%Y-%m-%d") + "|" + b.cik; b["confidence"] = ""; b["reason"] = ""
    b["share"] = [min(max((stab_units(rs, last, k, dt.year) or 0) / u, 0), 1) for k, dt, u in zip(b.bbl, b.date, b.ur)]
    b["pred"] = [v * I.ratio(bo, 0 if n else s, n, vd.year, dt.year) for v, bo, s, n, vd, dt in zip(b.val_last, b.bo, b.share, b.new, b.val_last_date, b.date)]
    b["ea"] = b.val_last / b.amt - 1; b["ei"] = b.pred / b.amt - 1
    ev = b.groupby("ev").agg(date=("date","first"), n=("bbl","size"), nm=("name","first"), appr=("val_last","sum"), pred=("pred","sum"), sale=("amt","sum"), cf=("confidence","first"), why=("reason","first")).sort_values("date")
    ev["ea"] = ev.appr / ev.sale - 1; ev["ei"] = ev.pred / ev.sale - 1
    EV = [dict(d=r.date.strftime("%Y-%m"), nm=tc(r.nm), n=int(r.n), appr=round(r.appr), pred=round(r.pred), sale=round(r.sale), ea=round(r.ea, 3), ei=round(r.ei, 3), cf=r.cf, why=r.why) for r in ev.itertuples()]
    b.to_csv(D + "/backtest_buildings.csv", index=False)
    tab = {}
    for bo in ["MN","BK","BX","QN"]:
        for sh, lab in [(0, "market-rate"), (1, "fully stabilized")]:
            tab["%s, pre-1974, %s" % (BN[bo], lab)] = {y: round(100 * I.ratio(bo, sh, False, 2019, y), 1) for y in range(FIRST_YEAR, CUR + 1)}
    tab["Built 1974 or later, citywide"] = {y: round(100 * I.ratio("MN", 0, True, 2019, y), 1) for y in range(FIRST_YEAR, CUR + 1)}
    S = dict(NSALES="{:,}".format(I.n), NPROPS=len(c), MEDAGE=round(float(c.age.median()), 1), REP80=int((d.rep >= .8).sum()), RE80=int((d.re >= .8).sum()), RE100=int((d.re >= 1).sum()),
             BIDX=round(100 * float(b.ei.abs().median())), BAPPR=round(100 * float(b.ea.abs().median())), BN=len(b), EN=len(ev),
             BCL=int((b.ei.abs() < b.ea.abs()).sum()), ECL=int((ev.ei.abs() < ev.ea.abs()).sum()), BIG=int(ev.n.max()),
             EIDX=round(100 * float(ev.ei.abs().median())), EAPPR=round(100 * float(ev.ea.abs().median())), CUR=CUR)
    S["NCAND"] = len(x); S["NEXCL"] = len(excluded)
    S.update(OWNN=sum(1 for l in loans if l["on"]), OWND=sum(1 for l in loans if l["os"] == "deed"), BORN=sum(1 for l in loans if l["br"]),
             SAMEN=sum(1 for l in loans if l["sm"]), SOLDN=sum(1 for l in loans if l["sold"]), NLOANS=len(loans))
    tape = sorted([[round(l["b"] / l["v"], 3), round(l["b"] / (l["v"] * l["r"]), 3)] for l in loans], key=lambda t: -t[1])       # overview: one mark per loan
    idxs = {BN[bo]: dict(s=[round(100 * I.ratio(bo, 1, False, 2019, y), 1) for y in range(FIRST_YEAR, CUR + 1)], m=[round(100 * I.ratio(bo, 0, False, 2019, y), 1) for y in range(FIRST_YEAR, CUR + 1)]) for bo in ["BK","MN","BX","QN"]}
    S.update(OLD3=round(100 * float((c.age > 3).mean())), NEW1=round(100 * float((c.age <= 1).mean())), EAC=len(ev) - S["ECL"], ASOF=TODAY.strftime("%B %Y"),
             STAB80=int(((d.re >= .8) & (d.cl == "Older, mostly stabilized")).sum()))
    S.update(LOGN=log["n"], LOGFIRST=log["first"], LOGLAST=log["last"], LOGHASH=log["hash"], LOGSCORED=len([s for s in scored if s["v"] == "market"]), TODAY=TODAY.isoformat()[:7])
    html = open("app_template.html").read().replace("__EV__", json.dumps(EV)).replace("__IDX__", json.dumps(tab)).replace("__EXCL__", json.dumps(excluded)).replace("__SCORED__", json.dumps(scored)).replace("__TAPE__", json.dumps(tape, separators=(",", ":"))).replace("__IDXS__", json.dumps(idxs, separators=(",", ":")))
    for k, v in S.items(): html = html.replace("__%s__" % k, str(v))
    os.makedirs("docs", exist_ok=True); open("docs/index.html", "w").write(html); json.dump(loans, open("docs/loans.json", "w"), allow_nan=False); json.dump(S, open(D + "/summary.json", "w"), indent=1)
    print("app: %d loans | 80%%+ LTV reported %d, re-marked %d, above 100%% %d" % (len(d), S["REP80"], S["RE80"], S["RE100"]))
    print("test: %d buildings, %d events | median miss by building: index %d%% vs appraisal %d%% | by event: %d%% vs %d%% | index closer on %d buildings, %d events" % (S["BN"], S["EN"], S["BIDX"], S["BAPPR"], S["EIDX"], S["EAPPR"], S["BCL"], S["ECL"]))

WATCH = ["NLOANS","NPROPS","NSALES","REP80","RE80","RE100","BN","EN","BIDX","BAPPR","LOGSCORED"]
def compare():
    """Print what changed since the previous run, so a bad download is noticed before it is published."""
    a, b = D + "/summary_prev.json", D + "/summary.json"
    if not (os.path.exists(a) and os.path.exists(b)): return False
    old, new = json.load(open(a)), json.load(open(b)); print("-- changes since the last run"); bad = False
    for k in WATCH:
        if old.get(k) != new.get(k): print("   %-10s %s -> %s" % (k, old.get(k), new.get(k)))
    num = lambda v: float(str(v).replace(",", "")) if v is not None else 0.0
    for k in ("NLOANS","NSALES","NPROPS"):
        if num(old.get(k)) and abs(num(new.get(k)) / num(old.get(k)) - 1) > 0.15: bad = True; print("   CHECK: %s moved more than 15%%. Look at the data before publishing." % k)
    if all(old.get(k) == new.get(k) for k in WATCH): print("   no change in the headline numbers")
    return bad

def refresh():
    """Fetch new SEC filings and new deeds, rebuild everything, and report what changed. Publishing is a separate step."""
    import shutil
    if "@" not in CONTACT: sys.exit('A refresh contacts the SEC. Set your contact first, for example:  export SEC_CONTACT="Your Name you@school.edu"')
    if os.path.exists(D + "/summary.json"): shutil.copy(D + "/summary.json", D + "/summary_prev.json")
    for f in ("trusts.json", "acris_deeds.csv", "acris_bbls_done.txt", "hpd.csv"):                       # forces a new trust list and a full re-read of deeds
        if os.path.exists(D + "/" + f): os.remove(D + "/" + f)
    for name, fn in STEPS.items(): print("--", name); fn()
    if compare() and os.environ.get("TVC_STRICT"): sys.exit("Stopped: a headline count moved more than 15%. Nothing was published.")   # the scheduled run sets TVC_STRICT

STEPS = dict(trusts=step_trusts, edgar=step_edgar, panel=step_panel, city=step_city, index=step_index, screen=step_screen, hpd=step_hpd, owners=step_owners, app=step_app)
if __name__ == "__main__":
    os.makedirs(D, exist_ok=True); arg = sys.argv[1] if len(sys.argv) > 1 else "all"
    if arg == "refresh": refresh(); sys.exit()
    for name, fn in STEPS.items():
        if arg in ("all", name): print("--", name); fn()
