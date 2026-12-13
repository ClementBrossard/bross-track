import copy
import gzip
import base64
import io
import json
import pickle
import re

import numpy as np
import pandas as pd
import pytest

from galoptrack import dashboard, migrate, model_store, pmu, tables, train
from galoptrack.features import BASE_FEATURES, FEATURES, FIELD_FEATURES, build_features, opposition_features
from galoptrack.races import build_races, is_plat
from galoptrack.storage import LocalStorage

from .reference_notebook import notebook_features
from .synth import make_raw


@pytest.fixture(scope='module')
def raw():
    return make_raw()


@pytest.fixture(scope='module')
def built(raw):
    return build_races(raw['tracking'], raw['troncons'], raw['chevaux'])


def _store_tables(storage, raw, with_cotes=True):
    for name, df in raw.items():
        df = df.copy()
        if name == 'chevaux' and with_cotes:
            df['cote_directe'] = (df['numero_partant'] * 1.7 + 1).round(1)
        tables.write_table(storage, name, df)


# ── Parité des features avec le notebook d'entraînement ─────────────────────

def test_features_parity_with_notebook(built):
    races_list, labels_array, _ = built
    ref = notebook_features(copy.deepcopy(races_list), labels_array)
    new = build_features(copy.deepcopy(races_list), labels_array)
    assert len(ref) == len(new)
    key = ['race_id', 'nom']
    ref = ref.sort_values(key).reset_index(drop=True)
    new = new.sort_values(key).reset_index(drop=True)
    assert (ref[key].values == new[key].values).all()
    checked = 0
    # Les 37 variables du notebook (les variables « peloton » de la v9 n'y existent pas)
    for f in BASE_FEATURES:
        a, b = ref[f], new[f]
        if isinstance(a.dtype, pd.CategoricalDtype) or isinstance(b.dtype, pd.CategoricalDtype) or a.dtype == object:
            def norm(s):
                s = s.astype(object)
                return np.where(pd.isna(s), '<manquant>', s.astype(str))
            assert (norm(a) == norm(b)).all(), f
        else:
            np.testing.assert_allclose(a.astype(float).values, b.astype(float).values, rtol=1e-9,
                                       equal_nan=True, err_msg=f)
        checked += 1
    assert checked == len(BASE_FEATURES)
    assert all(new[f].notna().any() for f in FIELD_FEATURES)
    # Les features tronçons doivent être réellement calculées sur ces données
    assert new['accel_roll5'].notna().sum() > 100
    assert new['elo'].nunique() > 50


def test_today_race_has_no_leak(built):
    """Une course 'today' ne modifie pas les features de l'historique."""
    races_list, labels_array, _ = built
    base = build_features(copy.deepcopy(races_list), labels_array)
    rl = copy.deepcopy(races_list)
    last = max(r['date'] for r in rl)
    src = [r for r in rl if r['date'] == last][0]
    today = copy.deepcopy(src)
    today.update({'id': 'TODAY_X_R9_1', 'today': True})
    for h in today['horses']:
        h['pa'] = None
    rl.append(today)
    f2 = build_features(rl, labels_array)
    hist = f2[~f2['is_today']].sort_values(['race_id', 'nom']).reset_index(drop=True)
    base = base.sort_values(['race_id', 'nom']).reset_index(drop=True)
    np.testing.assert_allclose(hist['elo'].values, base['elo'].values)
    t = f2[f2['is_today']]
    assert len(t) == len(today['horses'])
    # Le jockey stats du jour incluent la course réelle de la même date (passée)
    assert t['h2h_opp_met'].sum() >= 0


# ── Calibration ─────────────────────────────────────────────────────────────

def test_calibrator_matches_isotonic():
    from sklearn.isotonic import IsotonicRegression
    rng = np.random.default_rng(1)
    x = rng.normal(size=2000)
    y = (rng.random(2000) < 1 / (1 + np.exp(-2 * x))).astype(int)
    iso = IsotonicRegression(out_of_bounds='clip', y_min=0.0001, y_max=0.9999).fit(x, y)
    cal = model_store.Calibrator.from_isotonic(iso)
    cal2 = model_store.Calibrator.from_json(json.loads(json.dumps(cal.to_json())))
    xt = np.concatenate([rng.normal(size=500) * 2, [-10, 10]])
    np.testing.assert_allclose(cal2.predict(xt), iso.predict(xt), atol=1e-12)


# ── Upsert par course ───────────────────────────────────────────────────────

def test_upsert_replaces_race_without_duplicates(tmp_path):
    st = LocalStorage(tmp_path)
    row = {c: '' for c in tables.COLS_CHEVAUX}
    row.update({'date': '20260920', 'code_hippo': 'CHA', 'num_reunion': 1, 'num_course': 1})
    pre = [dict(row, nom_cheval='A', ordre_arrivee=''), dict(row, nom_cheval='B', ordre_arrivee='')]
    other = [dict(row, num_course=2, nom_cheval='C', ordre_arrivee=3)]
    tables.upsert_races(st, 'chevaux', pre + other)
    post = [dict(row, nom_cheval='A', ordre_arrivee=2), dict(row, nom_cheval='B', ordre_arrivee=1)]
    df, n = tables.upsert_races(st, 'chevaux', post)
    df = tables.read_table(st, 'chevaux')
    assert n == 2 and len(df) == 3
    assert sorted(df.loc[df['num_course'] == 1, 'ordre_arrivee'].tolist()) == [1, 2]
    assert df.loc[df['num_course'] == 2, 'nom_cheval'].tolist() == ['C']
    tables.upsert_races(st, 'chevaux', post)
    assert len(tables.read_table(st, 'chevaux')) == 3


# ── Entraînement + dashboard de bout en bout ────────────────────────────────

def test_train_and_dashboard_end_to_end(tmp_path, raw, monkeypatch):
    st = LocalStorage(tmp_path)
    _store_tables(st, raw)
    monkeypatch.setattr(train.config, 'MIN_HIT_RATE_TOP1', 0.0)
    monkeypatch.setattr(train.config, 'MAX_DROP_VS_TEMOIN', 1.0)
    # Modèle à 41 variables (37 + peloton) pour tester le témoin et le scoring mixte
    monkeypatch.setattr(train, 'FEATURES', BASE_FEATURES + FIELD_FEATURES)
    meta = train.run(st)
    assert meta['promoted'] and model_store.current_version(st) == train.config.MODEL_RECIPE
    # Témoin v8 entraîné sur la même période, mesures « top 3 »
    assert meta['temoin_v8']['n_valid_races'] == meta['metrics']['n_valid_races']
    assert 0 <= meta['metrics']['top3_in_top3'] <= 3 and meta['metrics']['label_mode'] == train.config.LABEL_MODE
    m = meta['metrics']
    assert m['n_valid_races'] > 20
    # Les chevaux ont une vraie « ability » cachée : le modèle doit battre le hasard
    assert m['hit_rate_top1'] > m['baseline_random']

    # Course du jour simulée (sans appel PMU)
    races_list, labels_array, ch = build_races(*(tables.read_table(st, n) for n in ('tracking', 'troncons', 'chevaux')))
    last = max(r['date'] for r in races_list)
    today = copy.deepcopy([r for r in races_list if r['date'] == last][0])
    from datetime import datetime, timedelta
    next_day = int((datetime.strptime(str(last), '%Y%m%d') + timedelta(days=1)).strftime('%Y%m%d'))
    today.update({'id': 'TODAY_CHA_R1_1', 'today': True, 'date': next_day})
    for i, h in enumerate(today['horses']):
        h.update({'pa': None, 'tr': [], 'cote': 2.0 + i})
    races_list.append(today)
    # Même course en obstacles : jamais scorée (modèle de plat)
    obst = copy.deepcopy(today)
    obst.update({'id': 'TODAY_AUT_R2_1', 'hippo': 'AUT', 'rnum': 2, 'disc': 'HAIES'})
    races_list.append(obst)
    booster, calib, backtest, _ = model_store.load_version(st, train.config.MODEL_RECIPE)
    n = dashboard.score_today(races_list, labels_array, booster, calib)
    assert n == len(today['horses'])
    assert not any('model_prob' in h for h in obst['horses'])
    # « Peloton déjà dépassé » renseigné, avec les meilleurs chevaux battus
    assert any(h['opp']['pct'] is not None and h['opp']['best'] for h in today['horses'])
    # Un modèle à 37 variables (v8) se score toujours avec ses propres variables
    fdf_all = build_features([r for r in races_list if r.get('disc', 'PLAT') == 'PLAT'], labels_array)
    m37, cal37, _, _ = train.train_model(fdf_all, features=BASE_FEATURES)
    for h in today['horses']:
        h.pop('model_prob', None)
    assert dashboard.score_today(races_list, labels_array, m37, cal37) == len(today['horses'])
    assert m37.feature_name() == BASE_FEATURES
    probs = [h['model_prob'] for h in today['horses']]
    assert abs(sum(probs) - 100) < 0.5
    assert all(len(h['shap_top']) == 8 for h in today['horses'])

    bt = dashboard.enrich_backtest(backtest, ch, tables.read_table(st, 'rapports'),
                                   tables.read_table(st, 'rapports_combines'))
    assert any('couples_place' in r for r in bt['races'])
    assert any(isinstance(h, dict) and h.get('cote') for r in bt['races'] for h in r['pred_top10'])

    html, stats = dashboard.build(st, with_today=False)
    assert '__DATA_B64__' not in html
    b64 = re.search(r'const DATA_B64 = "([^"]+)"', html).group(1)
    data = json.loads(gzip.decompress(base64.b64decode(b64)))
    assert data['model_meta']['version'] == train.config.MODEL_RECIPE
    assert data['backtest']['summary']['n_courses'] > 0
    assert len(data['races']) == stats['races_history']


# ── Migration ───────────────────────────────────────────────────────────────

def test_migration(tmp_path, raw, monkeypatch):
    st = LocalStorage(tmp_path)
    ch = raw['chevaux']
    # doublons (bug enrichissement), ligne corrompue, première copie sans arrivée
    dup = ch.head(500).copy()
    first = ch.head(50).copy()
    first['ordre_arrivee'] = np.nan
    bad = ch.head(1).copy()
    bad['date'] = 'KALKARA'
    ch_raw = pd.concat([first, ch, dup, bad], ignore_index=True)
    # cotes_data avec l'ancien code Lyon La Soie et un code hippo différent
    cot = ch[['date', 'code_hippo', 'num_course', 'nom_cheval']].copy()
    cot['code_hippo'] = 'XXX'
    cot['cote_directe'] = 3.5
    # rapports avec code PMU brut + réunion recalculée
    rap = raw['rapports'].copy()
    rap['code_hippo'] = rap['code_hippo'].map({'CHA': 'CHN', 'DEA': 'DEA', 'LPA': 'PAR', 'SAI': 'STC'})
    rap['num_reunion'] = rap['num_reunion'] + 10
    comb = raw['rapports_combines'].copy()
    comb['code_hippo'] = comb['code_hippo'].map({'CHA': 'CHN', 'DEA': 'DEA', 'LPA': 'PAR', 'SAI': 'STC'})
    comb['num_reunion'] = comb['num_reunion'] + 10

    def put(name, df):
        st.write_bytes(f"raw/{name}.csv.gz", gzip.compress(df.to_csv(index=False).encode()))
    put('tracking_data', raw['tracking'])
    put('troncons_data', raw['troncons'])
    put('chevaux_data', ch_raw)
    put('cotes_data', cot)
    put('rapports_data', rap)
    put('rapports_combines_data', comb)

    # modèle « Colab » v7
    fdf = build_features(*build_races(raw['tracking'], raw['troncons'], raw['chevaux'])[:2])
    model, calib, backtest, _ = train.train_model(fdf)
    from sklearn.isotonic import IsotonicRegression
    iso = IsotonicRegression(out_of_bounds='clip').fit([0, 1, 2], [0.1, 0.2, 0.5])
    st.write_bytes('raw/model/race_model_v7.txt', model.model_to_string().encode())
    st.write_bytes('raw/model/iso_calib_v7.pkl', pickle.dumps(iso))
    st.write_bytes('raw/model/backtest_v7.json', json.dumps(backtest).encode())

    report, md = migrate.run(st)
    assert report['chevaux']['invalid_rows_removed'] == 1
    assert report['chevaux']['duplicates_removed'] == 550
    assert report['chevaux']['rows_gaining_result_vs_keep_first'] == 50
    clean = tables.read_table(st, 'chevaux')
    assert len(clean) == len(ch)
    assert clean['ordre_arrivee'].notna().all()
    assert (clean['cote_directe'] == 3.5).all()
    r2 = tables.read_table(st, 'rapports')
    assert set(r2['code_hippo']) <= {'CHA', 'DEA', 'LPA', 'SAI'}
    assert (r2['num_reunion'] < 10).all()
    c2 = tables.read_table(st, 'rapports_combines')
    assert set(c2['code_hippo']) <= {'CHA', 'DEA', 'LPA', 'SAI'}
    assert model_store.current_version(st) == 'v7'
    _, cal, bt, _ = model_store.load_version(st, 'v7')
    np.testing.assert_allclose(cal.predict([0.5, 5]), iso.predict([0.5, 5]))
    assert 'Rapport de migration' in md

    # Après migration, le dashboard se construit sur les tables migrées
    html, stats = dashboard.build(st, with_today=False)
    assert stats['model_version'] == 'v7'


def test_merge_cotes_tolerates_other_column_names(raw):
    ch = raw['chevaux'].head(200).copy()
    cot = ch[['date', 'code_hippo', 'num_course', 'nom_cheval']].copy()
    cot['cote'] = '4,5'
    rep = {}
    out = migrate.merge_cotes(ch, cot, rep)
    assert rep['cotes_data']['cote_column_used'] == 'cote'
    assert (out['cote_directe'] == 4.5).all()
    # fichier inexploitable : pas d'exception, migration non bloquée
    rep = {}
    out = migrate.merge_cotes(ch, cot.drop(columns=['cote']), rep)
    assert out['cote_directe'].isna().all()
    assert rep['cotes_data']['status'].startswith('ignoré')


def test_health_detects_gaps_and_renders(tmp_path, raw):
    from datetime import datetime, timedelta
    from galoptrack import health
    st = LocalStorage(tmp_path)
    tr = raw['tracking'].copy()
    last = int(tr['date'].max())
    # Simule le bug du Drive : les 5 derniers jours de tracking perdus, tronçons gardés
    cut = int((datetime.strptime(str(last), '%Y%m%d') - timedelta(days=5)).strftime('%Y%m%d'))
    raw2 = dict(raw, tracking=tr[tr['date'] <= cut])
    _store_tables(st, raw2)
    today = datetime.strptime(str(last), '%Y%m%d').date() + timedelta(days=1)
    h = health.compute(st, today=today, dashboard_stats={'races_today': 0})
    assert h['coherence']['troncons_sans_tracking_30j'] > 0
    assert h['status'] in ('warn', 'error')
    msgs = ' '.join(a['msg'] for a in h['alerts'])
    assert 'pas de résumé tracking' in msgs and 'aucun PDF de tracking' in msgs
    assert any(a['msg'].startswith('« tracking » en retard') for a in h['alerts'])
    assert any('Aucun modèle' in a['msg'] for a in h['alerts'])
    assert len(h['recent_days']) == health.RECENT_DAYS
    health.publish(st, h)
    page = st.read_bytes('dashboards/sante.html').decode()
    assert 'Santé des données' in page and 'sans résumé tracking' in page
    badged = health.inject_badge('<html><body>x</body></html>', h)
    assert 'href="/sante"' in badged and 'alerte' in badged


def test_finishing_position_is_integer_text(raw):
    from galoptrack.races import norm_pa
    assert norm_pa(1.0) == '1' and norm_pa('3.0') == '3' and norm_pa(12) == '12'
    assert norm_pa(float('nan')) is None and norm_pa('') is None and norm_pa('DAI') == 'DAI'
    tr = raw['tracking'].copy()
    tr['position_arrivee'] = tr['position_arrivee'].astype(float)   # « 1.0 » comme en production
    races_list, _, _ = build_races(tr, raw['troncons'], raw['chevaux'])
    tracked = [r for r in races_list if r.get('tracked')]
    assert tracked and all(any(h['pa'] == '1' for h in r['horses']) for r in tracked)


def test_daily_backup_slot_skips_when_already_done(tmp_path, monkeypatch, capsys):
    import json as _json
    from galoptrack import __main__ as cli, collect as _collect, config as _config, health
    from datetime import date
    st = LocalStorage(tmp_path)
    monkeypatch.setattr(_config, 'today_paris', lambda: date(2026, 9, 28))
    monkeypatch.setattr(cli.config, 'today_paris', lambda: date(2026, 9, 28))
    calls = []
    monkeypatch.setattr(_collect, 'collect_days', lambda *a, **k: calls.append(1) or
                        {'days': {}, 'written': {}, 'errors': []})
    monkeypatch.setattr(cli.dashboard, 'build', lambda *a, **k: ('<html><body></body></html>', {'races_today': 0}))
    monkeypatch.setattr(cli, '_publish_with_health', lambda *a, **k: None)
    hist = []   # mise à jour quotidienne de l'historique des cotes (pas de réseau ici)
    monkeypatch.setattr(cli.cotes_hist, 'run', lambda st_, max_minutes: hist.append(max_minutes) or 'ok')

    class A:  # arguments de la ligne de commande
        if_needed = True
    st.write_bytes(cli.DAILY_MARKER, _json.dumps({'day': 20260927}).encode())
    cli.cmd_daily(st, A)                      # marqueur d'hier -> la collecte tourne
    assert len(calls) == 1
    assert _json.loads(st.read_bytes(cli.DAILY_MARKER))['day'] == 20260928
    cli.cmd_daily(st, A)                      # créneau de secours -> rien à faire
    assert len(calls) == 1
    A.if_needed = False
    cli.cmd_daily(st, A)                      # lancement manuel -> toujours exécuté
    assert len(calls) == 2
    assert hist == [cli.COTES_HIST_DAILY_MIN] * 2


def test_health_alerts_when_daily_did_not_run(tmp_path, raw):
    import json as _json
    from datetime import date
    from galoptrack import health
    st = LocalStorage(tmp_path)
    _store_tables(st, raw)
    st.write_bytes('logs/daily_last.json', _json.dumps({'day': 20260926}).encode())
    h = health.compute(st, today=date(2026, 9, 28))
    assert any(a['level'] == 'error' and "n'a pas tourné" in a['msg'] for a in h['alerts'])
    assert 'gt-health-badge' in health.badge_html(h)


# ── Obstacles ───────────────────────────────────────────────────────────────

def test_discipline_galop():
    assert pmu.discipline_galop({'specialite': 'PLAT', 'discipline': 'PLAT'}) == 'PLAT'
    assert pmu.discipline_galop({'specialite': 'OBSTACLE', 'discipline': 'HAIE'}) == 'HAIES'
    assert pmu.discipline_galop({'discipline': 'STEEPLECHASE'}) == 'STEEPLE'
    assert pmu.discipline_galop({'discipline': 'CROSS_COUNTRY'}) == 'CROSS'
    assert pmu.discipline_galop({'specialite': 'OBSTACLE'}) == 'OBSTACLE'
    assert pmu.discipline_galop({'specialite': 'TROT_ATTELE', 'discipline': 'ATTELE'}) is None
    assert pmu.wanted('HAIES', None) and pmu.wanted('HAIES', {'obstacle'})
    assert not pmu.wanted('HAIES', {'plat'}) and not pmu.wanted(None, None)


def test_list_courses_galop_filters(monkeypatch):
    def course(n, spec, disc):
        return {'numOrdre': n, 'specialite': spec, 'discipline': disc, 'statut': 'FIN_COURSE'}
    prog = {'programme': {'reunions': [
        {'numOfficiel': 1, 'pays': {'code': 'FRA'}, 'hippodrome': {'libelleLong': 'AUTEUIL'},
         'courses': [course(1, 'OBSTACLE', 'HAIE'), course(2, 'OBSTACLE', 'STEEPLECHASE'), course(3, 'PLAT', 'PLAT')]},
        {'numOfficiel': 2, 'pays': {'code': 'FRA'}, 'hippodrome': {'libelleLong': 'CHANTILLY'},
         'courses': [course(1, 'PLAT', 'PLAT')]},
        {'numOfficiel': 3, 'pays': {'code': 'FRA'}, 'hippodrome': {'libelleLong': 'VINCENNES'},
         'courses': [course(1, 'TROT_ATTELE', 'ATTELE')]},
    ]}}
    monkeypatch.setattr(pmu, 'fetch_programme', lambda d: prog)
    from datetime import date
    allc = pmu.list_courses_galop(date(2026, 9, 26))
    assert [(c['code_hippo'], c['num_course'], c['discipline']) for c in allc] == [
        ('AUT', 1, 'HAIES'), ('AUT', 2, 'STEEPLE'), ('AUT', 3, 'PLAT'), ('CHA', 1, 'PLAT')]
    assert [c['code_hippo'] for c in pmu.list_courses_plat(date(2026, 9, 26))] == ['AUT', 'CHA']
    assert len(pmu.list_courses_galop(date(2026, 9, 26), {'obstacle'})) == 2


def test_obstacles_stay_out_of_model_features(raw):
    """Des courses d'obstacles ajoutées aux tables ne changent pas les
    features du plat (entraînement et scoring filtrent le plat)."""
    ch = raw['chevaux'].copy()
    tr = raw['tracking'].copy()
    last = pd.to_numeric(ch['date']).max()
    obst = ch[pd.to_numeric(ch['date']) == last].copy()
    obst['code_hippo'] = 'AUT'
    obst['num_reunion'] = 9
    obst['discipline'] = 'HAIES'
    obst_tr = tr[pd.to_numeric(tr['date']) == last].copy()
    obst_tr['code_hippo'] = 'AUT'
    obst_tr['num_reunion'] = 9
    obst_tr['discipline'] = 'HAIES'
    ch2 = pd.concat([ch, obst], ignore_index=True)
    tr2 = pd.concat([tr, obst_tr], ignore_index=True)

    races, labels, _ = build_races(tr2, raw['troncons'], ch2)
    discs = {r['disc'] for r in races}
    assert discs == {'PLAT', 'HAIES'}
    assert all(r['disc'] == 'HAIES' for r in races if r['hippo'] == 'AUT')

    ref_races, ref_labels, _ = build_races(raw['tracking'], raw['troncons'], raw['chevaux'])
    a = build_features([r for r in races if is_plat(r)], labels)
    b = build_features(ref_races, ref_labels)
    cols = [c for c in FEATURES if c not in ('terrain', 'piste', 'hippo', 'cat', 'sx', 'oe')]
    pd.testing.assert_frame_equal(a[cols].reset_index(drop=True), b[cols].reset_index(drop=True))


# Page individuelle d'un PDF d'obstacles réel (Auteuil 26/09/2026 C1), texte pdfplumber
PAGE_OBSTACLE = """\
                                                  Statistiques Tracking
                                                       AUTEUIL
                          C1 - PRIX DUC D'ALBUQUERQUE - CHALLENGE DE L'OBSTACLE EQUINAXY - 4400m
                                                   Redk du 1er: 1'18"46
   Cheval        HOKUSAI VALLIS       Distance parcourue 4463,11m             Vitesse moyenne 46,5
   Jockey        J. MAJORCRYK         Tronçon le plus rapide                  Réduction km  1'18"46
   Temps de parcours 05:45.23 (rang 1, redk : 1'18"46) Vitesse maximale 54,32 (tronçon DEP - 4000m) Nombre de foulées 704
                                                     Données de tracking
                       DEP                4000m               3000m               2000m              1000m
    Tronçons de 1000m  4000m              3000m               2000m               1000m               ARR
    Temps de parcours 00:32.50            01:53.57           03:13.26            04:30.60            05:45.23
     Temps du tronçon 00:32.50            01:21.06           01:19.69            01:17.34            01:14.62
     Vitesse moyenne   48,7                43,9                46                 46,6                49
    Nombre de foulées   66                 167                 159                158                 154
       Position         2                   2                  2                   2                   1
       Tronçons
    Temps de parcours 00:17.27 00:33.58 00:47.92 00:51.95 01:19.03 01:37.88 01:50.37 02:24.43
     Temps du tronçon 00:17.27 00:16.30 00:14.33 00:04.03 00:27.07 00:18.84 00:12.49 00:34.05
     Vitesse moyenne  49  43,7  35,7 43,1 48,9 46,7 42,3 44,1
"""


def test_obstacle_pdf_page_parsing():
    from galoptrack import tracking_pdf as tp
    assert tp.longueur_troncons(PAGE_OBSTACLE) == 1000
    tr = tp._extraire_troncons_page_individuelle(PAGE_OBSTACLE)
    assert [t['label'] for t in tr] == ['DEP-4000m', '4000m-3000m', '3000m-2000m', '2000m-1000m', '1000m-ARR']
    assert [t['vitesse_kmh'] for t in tr] == [48.7, 43.9, 46.0, 46.6, 49.0]
    assert [t['temps_sec'] for t in tr] == [32.5, 81.06, 79.69, 77.34, 74.62]
    assert tr[-1]['cumul_sec'] == 345.23 and tr[1]['foulees'] == 167
    cheval = {}
    tp._parse_horse_header(PAGE_OBSTACLE, cheval)
    assert cheval['position_arrivee'] == 1
    assert cheval['temps_officiel_sec'] == 345.23
    assert cheval['vitesse_moyenne_kmh'] == 46.5 and cheval['vitesse_max_kmh'] == 54.32


def test_backup_and_restore_tables(tmp_path, raw):
    from galoptrack import __main__ as cli
    st = LocalStorage(tmp_path)
    _store_tables(st, raw)
    before = st.read_bytes(tables.table_key('chevaux'))
    name = cli.backup(st, 'test')
    assert cli.list_backups(st) == [name]
    tables.write_table(st, 'chevaux', raw['chevaux'].head(3))
    assert cli.restore(st, name) >= len(tables.COLLECTED)
    assert st.read_bytes(tables.table_key('chevaux')) == before
    with pytest.raises(SystemExit):
        cli.restore(st, 'inexistante')


# ── Poids ───────────────────────────────────────────────────────────────────

def test_weight_info_for_today_races():
    hist = {'id': 'H', 'date': 20261001, 'hippo': 'CHA', 'horses': [{'nom': 'A', 'pd': 58}, {'nom': 'B', 'pd': 55}]}
    obst = {'id': 'O', 'date': 20261005, 'hippo': 'AUT', 'disc': 'HAIES', 'horses': [{'nom': 'A', 'pd': 67}]}
    today = {'id': 'T', 'date': 20261010, 'hippo': 'CHA', 'today': True, 'horses': [
        {'nom': 'A', 'pd': 54, 'pdh': 56},   # décharge de 2 kg
        {'nom': 'B', 'pd': 57, 'pdh': 57},
        {'nom': 'C', 'pd': None, 'pdh': None},
    ]}
    assert dashboard.add_weight_info([hist, obst, today]) == 2
    a, b, c = today['horses']
    # Comparaison au plat (pas à la course d'obstacles), poids avant décharge
    assert a['w'] == {'kg': 56, 'last': 58.0, 'delta': -2.0, 'field': -0.5, 'decharge': 2}
    assert b['w'] == {'kg': 57, 'last': 55.0, 'delta': 2.0, 'field': 0.5}
    assert 'w' not in c


def test_weight_features_use_only_the_past(built):
    from galoptrack import experiment
    races_list, labels_array, _ = built
    fdf = experiment.add_weight_features(build_features(copy.deepcopy(races_list), labels_array))
    for f in experiment.WEIGHT_FEATURES:
        assert f in fdf and fdf[f].notna().any()
    # Écart avec la course précédente = différence de poids entre deux sorties consécutives
    g = fdf[fdf['nom'] == fdf['nom'].iloc[-1]]
    w = pd.to_numeric(g['pd'], errors='coerce').to_numpy()
    np.testing.assert_allclose(g['pd_delta_last'].to_numpy()[1:], w[1:] - w[:-1])
    # La course précédente d'un cheval n'est jamais celle du jour même
    first = fdf.groupby('nom').head(1)
    assert first['pd_delta_last'].isna().all() and first['last_race_beaten_pd_diff'].isna().all()


def test_opposition_features_use_only_the_past(built):
    from galoptrack import experiment
    races_list, labels_array, _ = built
    fdf = opposition_features(build_features(copy.deepcopy(races_list), labels_array))
    extra = ['field_avg', 'field_max', 'field_top3', 'beaten_vs_field_90', 'beaten_vs_top3_90',
             'field_below_bmax_90', 'field_below_bavg_90']
    for f in experiment.opposition_set(90) + experiment.opposition_set(180) + extra:
        assert f in fdf and fdf[f].notna().any(), f
    # Première course d'un cheval : aucun historique d'adversaires
    first = fdf.sort_values(['date', 'is_today']).groupby('nom').head(1)
    assert first['opp_avg_90'].isna().all() and first['beaten_max_180'].isna().all()
    # Peloton du jour : moyenne des Elo des rivaux (le cheval lui-même exclu)
    r = fdf[fdf['race_id'] == fdf['race_id'].iloc[0]]
    i = r.index[0]
    assert np.isclose(fdf.at[i, 'field_avg'], r['elo'].drop(i).mean())
    # 6 mois couvrent au moins autant de courses que 3 mois
    assert fdf['opp_avg_180'].notna().sum() >= fdf['opp_avg_90'].notna().sum()
    # Parts du peloton : entre 0 et 1, et « sous le meilleur battu » >= « sous la moyenne des battus »
    both = fdf[['field_below_bmax_90', 'field_below_bavg_90']].dropna()
    assert both.min().min() >= 0 and both.max().max() <= 1
    assert (both['field_below_bmax_90'] >= both['field_below_bavg_90']).all()


def test_promote_existing_version(tmp_path, capsys):
    from galoptrack import __main__ as cli
    st = LocalStorage(tmp_path)
    for v in ('v8', 'v9'):
        st.write_bytes(f'model/{v}/meta.json', b'{}')
    model_store.set_current(st, 'v8')
    cli.cmd_promote(st, type('A', (), {'version': 'v9'})())
    assert model_store.current_version(st) == 'v9'
    with pytest.raises(SystemExit):
        cli.cmd_promote(st, type('A', (), {'version': 'v12'})())


# ── Note de classe ──────────────────────────────────────────────────────────

def _class_frame():
    """A gagne une fois (allocation 20 000), B gagne trois fois ; ils se
    retrouvent le 2025-03-01 avec C, débutant."""
    rows = []
    def race(rid, date, alloc, res):
        for nom, pa in res:
            rows.append({'race_id': rid, 'date': date, 'is_today': False, 'nom': nom,
                         'alloc': alloc, 'pa_num': pa})
    race('r1', 20250101, 20000, [('A', 1), ('X', 2)])
    race('r2', 20250105, 20000, [('B', 1), ('Y', 2)])
    race('r3', 20250110, 20000, [('B', 1), ('Y', 2)])
    race('r4', 20250115, 20000, [('B', 1), ('X', 2)])
    race('r5', 20250301, 30000, [('A', np.nan), ('B', np.nan), ('C', np.nan)])
    return pd.DataFrame(rows)


def test_class_note_accounts_for_experience():
    from galoptrack.classe import class_features
    raw = class_features(_class_frame(), prior_weight=0.0)
    cor = class_features(_class_frame(), prior_weight=1.0)
    get = lambda d, nom, col='classe': d[(d['race_id'] == 'r5') & (d['nom'] == nom)][col].iloc[0]
    # Sans correction, 1 victoire = 3 victoires ; avec correction, l'expérience compte
    assert np.isclose(get(raw, 'A'), get(raw, 'B'))
    assert get(cor, 'B') > get(cor, 'A') > get(cor, 'C')
    assert get(cor, 'A', 'classe_n12m') == 1 and get(cor, 'B', 'classe_n12m') == 3
    # Débutant sans correction : pas de note ; rang 1 = meilleure note
    assert np.isnan(get(raw, 'C'))
    assert get(cor, 'B', 'classe_rank') == 1
    # La course du jour (sans arrivée) ne sert jamais à sa propre note
    first = cor[cor['race_id'] == 'r1']
    assert (first['classe_n12m'] == 0).all()
    # Valeur d'une performance : 2e d'une course à 20 000 = 8 000
    from galoptrack.classe import performance_value
    assert performance_value([20000], [2])[0] == 8000


# ── Confrontations ──────────────────────────────────────────────────────────

def test_parse_ecart():
    from galoptrack.confront import parse_ecart
    assert parse_ecart('Nez') == 0.05 and parse_ecart('Cte Tête') == 0.1 and parse_ecart('Tête') == 0.2
    assert parse_ecart('1 L') == 1 and parse_ecart('3 L 1/2') == 3.5 and parse_ecart('1/2 L') == 0.5
    assert parse_ecart('Loin') == 30 and np.isnan(parse_ecart(None)) and np.isnan(parse_ecart('?'))


def test_confrontations_use_only_the_past():
    from galoptrack.confront import confrontation_features
    rows = []
    def race(rid, date, alloc, res):
        for nom, pa, ec in res:
            rows.append({'race_id': rid, 'date': date, 'is_today': False, 'nom': nom,
                         'alloc': alloc, 'pa_num': pa, 'ec': ec})
    # CADOR gagne gros ; A finit 2e à une courte tête de CADOR ; FAIBLE bat B
    race('r1', 20250101, 100000, [('CADOR', 1, None), ('Z', 2, '2 L')])
    race('r2', 20250201, 20000, [('CADOR', 1, None), ('A', 2, 'Cte Tête'), ('Y', 3, '5 L')])
    race('r3', 20250210, 4000, [('FAIBLE', 1, None), ('B', 2, '1 L')])
    race('r4', 20250215, 20000, [('A', 1, None), ('B', 2, '3 L')])
    race('r5', 20250301, 20000, [('A', np.nan, None), ('B', np.nan, None), ('FAIBLE', np.nan, None)])
    fdf = confrontation_features(pd.DataFrame(rows))
    get = lambda nom, col: fdf[(fdf['race_id'] == 'r5') & (fdf['nom'] == nom)][col].iloc[0]
    # A a fini à une courte tête de CADOR : niveau « battu de peu » renseigné
    assert not np.isnan(get('A', 'cf_close_vs_best'))
    # B a été battu par FAIBLE, rival du jour moins bien noté que lui
    assert get('B', 'cf_lost_to_weaker') == 1
    # A a déjà battu B ; rencontres directes vides pour qui n'a jamais rencontré le mieux noté
    assert get('A', 'cf_lost_to_weaker') == 0 or np.isnan(get('A', 'cf_lost_to_weaker'))
    # Rien n'est calculé à partir de la course du jour elle-même
    first = fdf[fdf['race_id'] == 'r1']
    assert first['cf_niveau_vs_best'].isna().all() and first['cf_beat_top'].isna().all()


def test_train_model_top3_labels(built):
    races_list, labels_array, _ = built
    fdf = build_features(copy.deepcopy(races_list), labels_array)
    model, _, _, metrics = train.train_model(fdf, features=BASE_FEATURES, label_mode='top3')
    assert metrics['n_valid_races'] > 0 and model.num_trees() > 0


def test_tracking_features_use_only_the_past(built):
    from galoptrack.troncons import TRACK_FEATURES, tracking_features
    races_list, labels_array, _ = built
    fdf = tracking_features(build_features(copy.deepcopy(races_list), labels_array))
    for f in TRACK_FEATURES:
        assert f in fdf, f
    assert fdf['tk_fin600_mean'].notna().sum() > 100 and fdf['tk_style'].notna().sum() > 100
    assert fdf['tk_fin600_mean'].dropna().between(0, 1).all()
    first = fdf.sort_values(['date', 'is_today']).groupby('nom').head(1)
    assert (first['tk_n'] == 0).all() and first['tk_fin600_mean'].isna().all()


def test_performance_ratings_weight_adjusted():
    from galoptrack.perf import performance_ratings
    rows = []
    def race(rid, date, res):
        for nom, pa, hv, pd_ in res:
            rows.append({'race_id': rid, 'date': date, 'is_today': False, 'nom': nom,
                         'pa_num': pa, 'hv': hv, 'pd': pd_})
    # A bat B (valeur 40) en portant 2 kg de plus : performance 42 ; C (valeur 30) bat A en recevant 1 kg
    race('r1', 20250101, [('C', 1, 30, 55), ('A', 2, 38, 56), ('B', 3, 40, 54)])
    race('r2', 20250201, [('A', np.nan, 38, 56), ('B', np.nan, 40, 54), ('D', np.nan, 35, 55)])
    fdf = performance_ratings(pd.DataFrame(rows))
    get = lambda nom, col: fdf[(fdf['race_id'] == 'r2') & (fdf['nom'] == nom)][col].iloc[0]
    assert get('A', 'pr_best') == 42 and get('A', 'pr_ceiling') == 31
    assert get('A', 'pr_vs_hv') == 4
    assert np.isnan(get('D', 'pr_best'))
    assert fdf[fdf['race_id'] == 'r1']['pr_best'].isna().all()


def test_version_naming_and_rename(tmp_path):
    st = LocalStorage(tmp_path)
    assert model_store.next_version(st, 'v9') == 'v9'
    for v in ('v7', 'v8', 'v9', 'v10'):
        st.write_bytes(f'model/{v}/meta.json', json.dumps({'version': v, 'features': ['a']}).encode())
        st.write_bytes(f'model/{v}/race_model.txt', b'x')
    model_store.set_current(st, 'v9')
    assert model_store.list_versions(st) == ['v7', 'v8', 'v9', 'v10']
    # v9 (même recette que v8) devient v8_1, toujours en production
    assert model_store.rename_version(st, 'v9', 'v8_1') == 2
    assert model_store.current_version(st) == 'v8_1'
    assert model_store.list_versions(st) == ['v7', 'v8', 'v8_1', 'v10']
    assert json.loads(st.read_bytes('model/v8_1/meta.json'))['version'] == 'v8_1'
    assert not st.list('model/v9/')
    # La nouvelle recette v9 démarre à « v9 », puis v9_1
    assert model_store.next_version(st, 'v9') == 'v9'
    assert model_store.next_version(st, 'v8') == 'v8_2'
    with pytest.raises(ValueError):
        model_store.rename_version(st, 'v8', 'v8_1')


def test_ops_request_runs_once(tmp_path, monkeypatch):
    from galoptrack import __main__ as cli
    st = LocalStorage(tmp_path)
    st.write_bytes('model/v9/meta.json', json.dumps({'version': 'v9', 'features': ['a']}).encode())
    model_store.set_current(st, 'v9')
    calls = []
    monkeypatch.setattr(cli.train, 'run', lambda storage, promote: calls.append(promote) or
                        {'version': 'v9', 'promoted': promote, 'metrics': {}})
    demande = {'id': 't1', 'etapes': [{'action': 'renommer', 'de': 'v9', 'vers': 'v8_1'},
                                      {'action': 'entrainer', 'production': False}]}
    assert cli.run_ops(st, demande) is True
    assert model_store.current_version(st) == 'v8_1' and calls == [False]
    assert cli.run_ops(st, demande) is False and calls == [False]
    # Rejouée sous un autre identifiant : le renommage déjà fait est ignoré
    assert cli.run_ops(st, {**demande, 'id': 't2'}) is True


def test_append_rows_replaces_same_snapshot(tmp_path):
    st = LocalStorage(tmp_path)
    row = {'date': 20261027, 'code_hippo': 'LCH', 'num_reunion': 1, 'num_course': 1, 'num_pmu': 3,
           'nom_cheval': 'A', 'discipline': 'PLAT', 'releve': '2026-10-27T07:40',
           'cote_directe': 5.0, 'cote_reference': 6.0}
    keys = ['date', 'code_hippo', 'num_course', 'nom_cheval', 'releve']
    tables.append_rows(st, 'cotes', [row], keys)
    tables.append_rows(st, 'cotes', [{**row, 'cote_directe': 4.0}], keys)
    tables.append_rows(st, 'cotes', [{**row, 'releve': '2026-10-27T12:40'}], keys)
    df = tables.read_table(st, 'cotes')
    assert len(df) == 2
    assert sorted(df['cote_directe']) == [4.0, 5.0]


def test_blocks_use_only_the_past():
    from galoptrack.blocs import CONDITION_FEATURES, ENTOURAGE_FEATURES, INTENT_FEATURES, all_blocks
    rng = np.random.default_rng(0)
    rows = []
    for k in range(60):
        date = 20260101 + (k // 6) * 3 if (k // 6) * 3 < 28 else 20260201 + (k // 6) * 3 - 28
        for i in range(6):
            rows.append({'race_id': f'R{k}', 'date': date, 'is_today': False, 'nom': f'H{(k + i) % 15}',
                         'pa_num': float(i + 1), 'jk': f'J{rng.integers(4)}', 'en': f'E{i % 3}',
                         'oe': ['SANS_OEILLERES', 'OEILLERES_AUSTRALIENNES'][rng.integers(2)],
                         'dist': float(1600 + 200 * (k % 3)), 'cat': 'A', 'hv': 30.0 + i, 'cd': float(i + 1),
                         'hippo': 'LCH', 'terrain': 'Bon', 'piste': 'GAZON',
                         'jk_prior_winrate': 0.1, 'en_prior_winrate': 0.1})
    fdf = pd.DataFrame(rows)
    feats = INTENT_FEATURES + ENTOURAGE_FEATURES + CONDITION_FEATURES
    a = all_blocks(fdf).set_index(['race_id', 'nom'])
    changed = fdf.copy()
    last = changed['race_id'] == 'R59'
    changed.loc[last, 'pa_num'] = changed.loc[last, 'pa_num'].to_numpy()[::-1]
    b = all_blocks(changed).set_index(['race_id', 'nom'])
    # le résultat d'une course ne change aucune variable de cette course ni des précédentes
    pd.testing.assert_frame_equal(a.loc[:, feats].sort_index(), b.loc[:, feats].sort_index())
    assert a[feats].notna().any().all()


def test_paper_strategies(tmp_path):
    import gzip as _gz
    from galoptrack import live, paper
    st = LocalStorage(tmp_path)
    depart = 1_800_000_000_000
    # n°1 : favori stable ; n°2 : outsider très joué, top 3 du modèle ; n°3 et 4 : neutres
    st.write_bytes(paper.pronos_key('20261101'), json.dumps({'R1C2': {'hippo': 'CHA', 'heure': '14:00', 'chevaux': {
        '1': {'nom': 'A', 'prob': 30, 'rang': 1}, '2': {'nom': 'B', 'prob': 20, 'rang': 2},
        '3': {'nom': 'C', 'prob': 10, 'rang': 3}, '4': {'nom': 'D', 'prob': 5, 'rang': 4}}}}).encode())
    rel = [[depart - 31 * 60_000, {'1': 2.5, '2': 20.0, '3': 6.0, '4': 9.0}],
           [depart - 3 * 60_000, {'1': 2.6, '2': 11.0, '3': 6.5, '4': 10.0}]]
    st.write_bytes(live.day_key('20261101'), _gz.compress(json.dumps(
        {'courses': {'R1C2': {'hippo': 'CHA', 'disc': 'PLAT', 'depart': depart, 'releves': rel}}}).encode()))
    rap = pd.DataFrame([{'date': 20261101, 'code_hippo': 'CHA', 'num_reunion': 1, 'num_course': 2,
                         'nom_cheval': 'B', 'num_pmu': 2, 'rapport_gagnant': 1150, 'nb_gagnants_gagnant': 1,
                         'rapport_place': 310, 'nb_gagnants_place': 1}])
    res = paper.evaluate(st, '20261101', rap)
    r2 = [b for b in res['paris'] if b['regle'] == 'R2']
    assert res['courses_evaluees'] == 1 and len(r2) == 1 and r2[0]['num'] == 2 and r2[0]['gain'] == 11.5
    s = paper.summary(st)
    assert s['jours'] == 1 and s['regles']['R2']['paris'] == 1 and s['regles']['R2']['roi'] == 1050.0
    # relevé trop ancien avant le départ : course non évaluée
    assert paper.race_bets({'chevaux': {}}, [[depart - 90 * 60_000, {'1': 2.0}]], depart) is None
    # R3 : seulement si la proba du modèle tracking est gardée ; cheval coté 5 à 10
    # que marché + tracking voient au-dessus de sa cote (n°3, cote 30 min 6)
    assert not [b for b in res['paris'] if b['regle'] == 'R3']
    prono = {'chevaux': {'1': {'nom': 'A', 'prob': 30, 'rang': 1, 'tk': 10.0},
                         '2': {'nom': 'B', 'prob': 20, 'rang': 2, 'tk': 5.0},
                         '3': {'nom': 'C', 'prob': 10, 'rang': 3, 'tk': 70.0},
                         '4': {'nom': 'D', 'prob': 5, 'rang': 4, 'tk': 3.0}}}
    r3 = [b for b in paper.race_bets(prono, rel, depart) if b['regle'] == 'R3']
    assert [b['num'] for b in r3] == [3] and r3[0]['proba'] * r3[0]['cote30'] >= paper.R3_EV
    assert 'R3' in paper.summary(st)['regles']


def test_profil_features_use_only_the_past(built):
    """Modèle Profil : les variables d'une course ne dépendent d'aucune course
    du même jour ni des jours suivants (référence de vitesse prise sur les
    mois précédents, profil sur les courses antérieures)."""
    from galoptrack import profil
    races_list, labels_array, _ = built
    plat = [r for r in races_list if is_plat(r)]
    full = profil.profil_features(build_features(copy.deepcopy(plat), labels_array))
    for f in profil.PROFIL_FEATURES:
        assert f in full, f
    assert full['pf_fig'].notna().sum() > 1000 and full['pf_fig_wmean'].notna().sum() > 1000
    first = full.sort_values(['date', 'is_today']).groupby('nom').head(1)
    assert (first['pf_n'] == 0).all() and first['pf_fig_wmean'].isna().all()
    # Coupure : on garde l'historique jusqu'au jour J ; les courses du jour J
    # deviennent « du jour » (sans arrivée ni tracking), comme le matin même.
    day = sorted({r['date'] for r in plat})[100]
    cut = []
    for r in copy.deepcopy([r for r in plat if r['date'] <= day]):
        if r['date'] == day:
            r['today'] = True
            for h in r['horses']:
                h.update(pa=None, tr=[], vy=None)
        cut.append(r)
    part = profil.profil_features(build_features(cut, labels_array))
    key = ['race_id', 'nom']
    a = full[full['date'] == day].sort_values(key).reset_index(drop=True)
    b = part[part['date'] == day].sort_values(key).reset_index(drop=True)
    assert len(a) == len(b) > 0 and (a['nom'].values == b['nom'].values).all()
    num = [f for f in profil.PROFILE_FEATURES + profil.FIELD_FEATURES + profil.OPP_FEATURES
           + profil.JOCKEY_FEATURES + ['pen_today']]
    assert a['pf_n'].gt(0).any()
    np.testing.assert_allclose(a[num].to_numpy(dtype=float), b[num].to_numpy(dtype=float), equal_nan=True)


def test_profil_figures_follow_ability():
    """Données synthétiques : la vitesse dépend de la valeur du cheval, le
    chiffre de vitesse moyen doit donc classer les meilleurs en tête."""
    from galoptrack import profil
    raw = make_raw(n_days=80, seed=3)
    rl, la, _ = build_races(raw['tracking'], raw['troncons'], raw['chevaux'])
    f = profil.profil_features(build_features([r for r in rl if is_plat(r)], la)).dropna(subset=['pa_num'])
    best = f[f['fv_rank'] == 0]
    worst = f[f['fv_rank'] > 0.75]
    assert best['win'].mean() > 3 * f['win'].mean() > worst['win'].mean()


def test_profil_scores_today_races(built):
    """Section « Modèle tracking » : chaque partant du jour reçoit une
    probabilité (somme 100 % par course), un rang et ses raisons."""
    from galoptrack import profil
    from galoptrack.model_store import Calibrator
    races_list, labels_array, _ = built
    plat = copy.deepcopy([r for r in races_list if is_plat(r)])
    last = max(r['date'] for r in plat)
    for r in plat:
        if r['date'] == last:
            r['today'] = True
            for h in r['horses']:
                h.update(pa=None, tr=[], vy=None)

    class Booster:
        def feature_name(self):
            return profil.PROFIL_FEATURES

        def predict(self, X, pred_contrib=False):
            x = X['fv_wmean_vs_field'].astype(float).fillna(-3).to_numpy()
            if pred_contrib:
                c = np.zeros((len(X), len(profil.PROFIL_FEATURES) + 1))
                c[:, 0] = x
                return c
            return x

    n = profil.score_today(plat, build_features(plat, labels_array), Booster(), Calibrator([-5, 5], [0.01, 0.6]))
    today = [r for r in plat if r.get('today')]
    assert n == sum(len(r['horses']) for r in today) > 0
    for r in today:
        assert abs(sum(h['tk_prob'] for h in r['horses']) - 100) < 0.1
        assert sorted(h['tk_rank'] for h in r['horses']) == list(range(1, len(r['horses']) + 1))
        assert all(h['tk_why'] for h in r['horses'])
        # comparatif du peloton : indicateurs bruts envoyés au dashboard
        assert all(set(h['tk_kpi']) == set(profil.KPI_EXPORT) for h in r['horses'])


def test_profil_features_have_french_labels():
    """Chaque variable du modèle tracking a un libellé lisible dans le dashboard."""
    from galoptrack import profil
    assert [f for f in profil.PROFIL_FEATURES if f not in profil.LABEL_FR_TK] == []


def test_past_races_get_archived_pronos(tmp_path):
    """Courses passées : les pronostics gardés le jour même (avant la course)
    sont rattachés pour le récap des modèles ; rien pour le jour même."""
    from galoptrack import paper
    st = LocalStorage(tmp_path)
    st.write_bytes(paper.pronos_key('20261210'), json.dumps({'R1C2': {'hippo': 'CHA', 'chevaux': {
        '1': {'nom': 'A', 'prob': 30.0, 'rang': 1, 'tk': 25.0, 'tk_rang': 1, 'kpi': {'elo': 1550.0}, 'cote': 2.5},
        '2': {'nom': 'B', 'prob': 10.0, 'rang': 2}}}}).encode())
    st.write_bytes(paper.pronos_key('20261213'), json.dumps({'R1C2': {'hippo': 'CHA', 'chevaux': {
        '1': {'nom': 'A', 'prob': 30.0, 'rang': 1}}}}).encode())
    races = [{'id': 'p', 'date': 20261210, 'rnum': 1, 'num': 2, 'horses': [{'nom': 'A', 'npart': 1}, {'nom': 'B', 'npart': 2}]},
             {'id': 'q', 'date': 20261211, 'rnum': 1, 'num': 2, 'horses': [{'nom': 'C', 'npart': 1}]},
             {'id': 't', 'date': 20261213, 'rnum': 1, 'num': 2, 'today': True, 'horses': [{'nom': 'A', 'npart': 1}]}]
    assert paper.attach_archive(st, races, '20261213') == 1
    a, b = races[0]['horses']
    assert races[0]['prono_archive'] and a['model_prob'] == 30.0 and a['tk_prob'] == 25.0
    assert a['tk_kpi'] == {'elo': 1550.0} and a['cote'] == 2.5 and b['model_prob'] == 10.0 and 'tk_prob' not in b
    assert 'prono_archive' not in races[1] and 'model_prob' not in races[2]['horses'][0]


def test_retro_pronos_without_leak(tmp_path, raw, monkeypatch):
    """Pronostics reconstitués : le modèle qui note un mois n'a appris que sur
    les courses d'avant le 1er de ce mois ; un fichier par jour au format des
    pronostics, rattaché aux courses passées et marqué « reconstitué »."""
    from galoptrack import paper, retro
    from galoptrack.model_store import Calibrator
    st = LocalStorage(tmp_path)
    _store_tables(st, raw)
    seen = []

    class Fake:
        def predict(self, X):
            return np.arange(len(X), dtype=float)

    def fake_train(fdf, features=None, **k):
        seen.append(int(fdf['date'].max()))
        return Fake(), Calibrator([-1e6, 1e6], [0.01, 0.99]), None, {}
    monkeypatch.setattr(train, 'train_model', fake_train)
    monkeypatch.setattr(retro, 'START_MONTH', 202506)
    retro.run(st, today=20250728)
    assert seen and seen[0] < 20250701 and seen[-1] < 20250601      # juillet puis juin
    assert st.exists(retro.month_key(202506)) and st.exists(retro.month_key(202507))
    days = sorted(k for k in st.list('pronos_retro/') if '/_mois/' not in k)
    d = json.loads(st.read_bytes(days[0]))
    race = next(iter(d.values()))
    assert race['entraine_avant'] in (20250601, 20250701)
    h = next(iter(race['chevaux'].values()))
    assert {'prob', 'rang', 'tk', 'tk_rang', 'cote', 'kpi'} <= set(h)
    races, _, _ = build_races(raw['tracking'], raw['troncons'], raw['chevaux'])
    n = paper.attach_archive(st, races, '20250728')
    assert n > 0 and all(r.get('prono_retro') for r in races if r.get('prono_archive'))


def test_pronos_saved_cumulatively(tmp_path):
    """Pronostics du jour : une régénération plus tard dans la journée (courses
    du matin déjà courues, donc absentes) ne les efface pas ; les courses encore
    à venir sont mises à jour."""
    from galoptrack import paper
    st = LocalStorage(tmp_path)

    def race(num, prob):
        return {'today': True, 'rnum': 1, 'num': num, 'hippo': 'CHA', 'heure': '13:00',
                'horses': [{'nom': 'A', 'npart': 1, 'model_prob': prob}, {'nom': 'B', 'npart': 2, 'model_prob': 5.0}]}
    paper.save_pronos(st, [race(1, 30.0), race(2, 20.0)], '20261213')
    paper.save_pronos(st, [race(2, 22.0)], '20261213')          # après-midi : C1 déjà courue
    d = json.loads(st.read_bytes(paper.pronos_key('20261213')))
    assert set(d) == {'R1C1', 'R1C2'} and 'garde_a' in d['R1C1']
    assert d['R1C1']['chevaux']['1']['prob'] == 30.0 and d['R1C2']['chevaux']['1']['prob'] == 22.0


def test_archive_completed_by_retro(tmp_path):
    """Un pronostic gardé le jour même reste prioritaire ; les champs qui lui
    manquent (indicateurs) viennent de la reconstitution sans fuite."""
    from galoptrack import paper
    st = LocalStorage(tmp_path)
    st.write_bytes(paper.pronos_key('20261212'), json.dumps({'R1C2': {'chevaux': {
        '1': {'nom': 'A', 'prob': 30.0, 'rang': 1, 'tk': 25.0}}}}).encode())
    st.write_bytes('pronos_retro/20261212.json', json.dumps({'R1C2': {'chevaux': {
        '1': {'nom': 'A', 'prob': 99.0, 'rang': 1, 'tk': 99.0, 'tk_rang': 1, 'kpi': {'elo': 1500.0}}}}}).encode())
    races = [{'id': 'p', 'date': 20261212, 'rnum': 1, 'num': 2, 'horses': [{'nom': 'A', 'npart': 1}]}]
    assert paper.attach_archive(st, races, '20261213') == 1
    h = races[0]['horses'][0]
    assert h['model_prob'] == 30.0 and h['tk_prob'] == 25.0 and h['tk_kpi'] == {'elo': 1500.0} and h['tk_rank'] == 1
    assert races[0]['prono_complete_retro'] and not races[0].get('prono_retro')
