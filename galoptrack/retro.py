"""Pronostics reconstitués des courses passées, SANS FUITE TEMPORELLE
(« walk-forward ») : pour chaque mois M, la v9 (recette en production) et le
modèle tracking sont entraînés uniquement sur les courses d'AVANT le 1er du
mois M (calibration comprise, sur la fin de cette période), puis notent les
courses de plat du mois M.

- Les variables sont déjà calculées strictement avec les courses antérieures
  (Elo, profils, jockey… : voir les tests « use_only_the_past »).
- Cote du marché : cote ~30 min avant le départ (cotes_hist), sinon cote au
  départ (chevaux) — jamais d'information d'après la course.

Écrit pronos_retro/AAAAMMJJ.json (même format que pronos/, plus le mois
d'entraînement) et pronos_retro/_mois/AAAAMM.json (fait). Reprend là où le
dernier passage s'est arrêté, des mois les plus récents vers les plus anciens.
Le dashboard les montre sur les courses passées sans pronostic gardé le jour
même (paper.attach_archive), étiquetés « reconstitués »."""

import json
import logging
import re
import time
from datetime import date

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)

PREFIX = 'pronos_retro/'
START_MONTH = 202501          # premier mois reconstitué (au moins 18 mois d'historique avant)
_RC = re.compile(r'_R(\d+)_(\d+)$')


def day_key(day):
    return f"{PREFIX}{day}.json"


def month_key(month):
    return f"{PREFIX}_mois/{month}.json"


def _months(start, end):
    out, y, m = [], start // 100, start % 100
    while y * 100 + m <= end:
        out.append(y * 100 + m)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def _norm(p, races):
    s = pd.Series(p).groupby(races.to_numpy()).transform('sum').to_numpy()
    return np.where(s > 0, p / s * 100, np.nan)


def run(storage, max_minutes=300, today=None):
    from . import config, profil, train
    from .experiment import _attach_hist_odds
    from .features import FEATURES

    today = today or int(config.yyyymmdd(config.today_paris()))
    months = [m for m in _months(START_MONTH, today // 100)
              if not storage.exists(month_key(m)) or m == today // 100]
    if not months:
        return "Pronostics reconstitués : rien à faire."
    t0 = time.time()
    fdf = profil.profil_features(train.load_feature_frame(storage))
    fdf = _attach_hist_odds(storage, fdf)
    fdf['cote_mkt'] = fdf['cote_ref'].where(fdf['cote_ref'] > 1, fdf['cote'])
    log.info("Variables prêtes en %.0f s", time.time() - t0)
    done = []
    for m in sorted(months, reverse=True):             # les plus récents d'abord
        if (time.time() - t0) / 60 > max_minutes:
            log.info("Temps écoulé : la suite au prochain passage")
            break
        start = m * 100 + 1
        nxt = _months(m, m + 1)[-1] * 100 + 1 if m % 100 != 12 else (m // 100 + 1) * 10000 + 101
        test = fdf[(fdf['date'] >= start) & (fdf['date'] < min(nxt, today)) & fdf['pa_num'].notna()].copy()
        if not len(test):
            continue
        past = fdf[fdf['date'] < start]
        v9, v9_cal, _, _ = train.train_model(past, features=FEATURES, label_mode=config.LABEL_MODE)
        tk, tk_cal, _, _ = train.train_model(past, features=profil.PROFIL_FEATURES, label_mode='win')
        test['p_v9'] = _norm(v9_cal.predict(v9.predict(test[FEATURES])), test['race_id'])
        test['p_tk'] = _norm(tk_cal.predict(tk.predict(test[profil.PROFIL_FEATURES])), test['race_id'])
        test['r_v9'] = test.groupby('race_id')['p_v9'].rank(ascending=False, method='first')
        test['r_tk'] = test.groupby('race_id')['p_tk'].rank(ascending=False, method='first')
        _write_month(storage, test, m, start)
        done.append(m)
        log.info("Mois %s : %d courses reconstituées", m, test['race_id'].nunique())
    left = len(months) - len(done)
    return f"Pronostics reconstitués : {len(done)} mois faits ({', '.join(map(str, done))}), {left} restants."


def _r(v, nd=3):
    return None if v is None or pd.isna(v) else round(float(v), nd)


def _write_month(storage, test, month, start):
    from .profil import KPI_EXPORT
    by_day = {}
    for rid, g in test.groupby('race_id', sort=False):
        m = _RC.search(str(rid))
        if not m:
            continue
        day = str(int(g['date'].iloc[0]))
        chevaux = {}
        for row in g.itertuples(index=False):
            npart = getattr(row, 'npart', None)
            if npart is None or pd.isna(npart):
                continue
            chevaux[str(int(npart))] = {
                'nom': row.nom, 'prob': _r(row.p_v9, 2), 'rang': int(row.r_v9), 'tk': _r(row.p_tk, 2),
                'tk_rang': int(row.r_tk), 'cote': _r(row.cote_mkt, 1),
                'kpi': {k: _r(getattr(row, k, None)) for k in KPI_EXPORT}}
        if chevaux:
            by_day.setdefault(day, {})[f"R{int(m.group(1))}C{int(m.group(2))}"] = {
                'hippo': str(g['hippo'].iloc[0]), 'chevaux': chevaux, 'entraine_avant': start}
    for day, races in by_day.items():
        storage.write_bytes(day_key(day), json.dumps(races, ensure_ascii=False).encode('utf-8'),
                            content_type='application/json')
    storage.write_bytes(month_key(month), json.dumps({'mois': month, 'entraine_avant': start, 'jours': len(by_day),
                                                      'courses': sum(len(v) for v in by_day.values()),
                                                      'fait_le': date.today().isoformat()}).encode('utf-8'),
                        content_type='application/json')
