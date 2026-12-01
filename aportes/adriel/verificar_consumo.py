"""
Verificación independiente de la capa de consumo (data/consumo/, modelo en estrella).

Rol: Calidad y documentación (Adriel Zumaeta).

Solo lee archivos; no modifica nada del pipeline ni de data/. No reutiliza
src/capa_consumo.py: vuelve a comprobar con pandas, a partir de los CSV que
usa el tablero, que el modelo en estrella sea consistente consigo mismo y con
sus dos fuentes (data/features.parquet y data/klines_clean/).

Uso (desde la raíz del repositorio):
    python aportes/adriel/verificar_consumo.py
"""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

UMBRAL_ALERTA = 0.0011
UMBRAL_ESTRES = 0.0034
TOL = 1e-9
DIAS = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]
SIMBOLO_FUENTE = {1: "USDCUSDT", 2: "BUSDUSDT"}
SEVERIDAD_ID = {"normal": 1, "alerta": 2, "estres": 3}
# Carpeta de salida fija, junto al script: no se toma de la línea de comandos
# para que el script solo pueda escribir dentro de aportes/adriel/.
SALIDA = Path(__file__).resolve().parent / "resultados_consumo"


def chequeo(nombre, fallas, detalle=""):
    return {"chequeo": nombre, "fallas": int(fallas),
            "estado": "OK" if fallas == 0 else "REVISAR", "detalle": detalle}


def leer_csv(carpeta: Path, nombre: str) -> pd.DataFrame:
    return pd.read_csv(carpeta / f"{nombre}.csv", encoding="utf-8-sig")


def ts_desde_id(id_tiempo: pd.Series) -> pd.Series:
    return pd.to_datetime(id_tiempo.astype(str), format="%Y%m%d%H")


def tramos(ts: pd.Series) -> pd.DataFrame:
    ts = ts.sort_values().reset_index(drop=True)
    g = (ts.diff() != pd.Timedelta(hours=1)).cumsum()
    t = ts.groupby(g).agg(["min", "max", "size"])
    t.columns = ["desde", "hasta", "horas"]
    return t.reset_index(drop=True)


def verificar(carpeta: Path, features: Path, klines: Path):
    res = []
    fact = leer_csv(carpeta, "fact_paridad_hora")
    dt = leer_csv(carpeta, "dim_tiempo")
    dfu = leer_csv(carpeta, "dim_fuente")
    dev = leer_csv(carpeta, "dim_evento")
    dse = leer_csv(carpeta, "dim_severidad")
    consulta = leer_csv(carpeta, "consulta_prueba_horas_por_evento_fuente")

    # --- 1. Codificación declarada en data/consumo/README.md (UTF-8 con BOM)
    sin_bom = [p.name for p in sorted(carpeta.glob("*.csv"))
               if p.read_bytes()[:3] != b"\xef\xbb\xbf"]
    res.append(chequeo("CSV en UTF-8 con BOM (como dice data/consumo/README.md)",
                       len(sin_bom), f"sin_bom={sin_bom}"))

    # --- 2. Llaves primarias y foráneas
    for nombre, tabla, pk in [("fact_paridad_hora", fact, "id_tiempo"), ("dim_tiempo", dt, "id_tiempo"),
                              ("dim_fuente", dfu, "id_fuente"), ("dim_evento", dev, "id_evento"),
                              ("dim_severidad", dse, "id_severidad")]:
        malas = tabla[pk].isna().sum() + tabla[pk].duplicated().sum()
        res.append(chequeo(f"Llave primaria única y no nula: {nombre}.{pk}", malas))
    for fk, dim in [("id_tiempo", dt), ("id_fuente", dfu), ("id_evento", dev), ("id_severidad", dse)]:
        huerf = (~fact[fk].isin(dim[fk])).sum() + fact[fk].isna().sum()
        res.append(chequeo(f"Llave foránea sin huérfanos ni nulos: fact.{fk}", huerf))

    # --- 3. dim_tiempo: calendario completo y columnas coherentes con id_tiempo
    ts_dt = ts_desde_id(dt["id_tiempo"])
    esperado = pd.date_range(ts_dt.min(), ts_dt.max(), freq="h")
    res.append(chequeo("dim_tiempo: calendario horario continuo y sin repetidos",
                       abs(len(esperado) - len(dt)) + (ts_dt.diff().dropna() != pd.Timedelta(hours=1)).sum(),
                       f"{ts_dt.min()} a {ts_dt.max()}, {len(dt)} horas"))
    incoh = ((pd.to_datetime(dt["fecha"]) != ts_dt.dt.normalize()) | (dt["hora"] != ts_dt.dt.hour)
             | (dt["mes"] != ts_dt.dt.month) | (dt["anio"] != ts_dt.dt.year)
             | (dt["dia_semana"] != ts_dt.dt.dayofweek + 1)
             | (dt["nombre_dia"] != ts_dt.dt.dayofweek.map(dict(enumerate(DIAS))))).sum()
    res.append(chequeo("dim_tiempo: fecha, hora, mes, año y día de la semana coinciden con id_tiempo", incoh))
    tiene = dt["id_tiempo"].isin(fact["id_tiempo"]).astype(int)
    res.append(chequeo("dim_tiempo.tiene_dato = 1 solo si la hora está en la tabla de hechos",
                       (tiene != dt["tiene_dato"]).sum()))

    # --- 4. Medidas y banderas derivadas dentro de la tabla de hechos
    desv_calc = (fact["close_paridad"] - 1).abs()
    res.append(chequeo("desviacion_paridad = |close_paridad - 1|",
                       (~np.isclose(desv_calc, fact["desviacion_paridad"], atol=1e-12)).sum()))
    d = fact["desviacion_paridad"]
    sev_calc = np.where(d >= UMBRAL_ESTRES - TOL, 3, np.where(d >= UMBRAL_ALERTA, 2, 1))
    res.append(chequeo("id_severidad coherente con los umbrales de dim_severidad",
                       (sev_calc != fact["id_severidad"]).sum()))
    res.append(chequeo("en_alerta_o_estres = 1 si y solo si severidad es alerta o estrés",
                       ((fact["id_severidad"] >= 2).astype(int) != fact["en_alerta_o_estres"]).sum()))
    res.append(chequeo("supera_1pct = 1 si y solo si desviacion_paridad >= 0.01",
                       ((d >= 0.01).astype(int) != fact["supera_1pct"]).sum()))

    # --- 5. id_evento según las fechas de dim_evento
    ts_f = ts_desde_id(fact["id_tiempo"])
    ev_calc = pd.Series(0, index=fact.index)
    for _, e in dev[dev["id_evento"] > 0].iterrows():
        dentro = (ts_f >= pd.Timestamp(e["fecha_inicio"])) & (ts_f <= pd.Timestamp(e["fecha_fin"]))
        ev_calc[dentro] = e["id_evento"]
    res.append(chequeo("id_evento coincide con las ventanas de dim_evento (inicio 00:00 a fin 00:00)",
                       (ev_calc != fact["id_evento"]).sum()))

    # --- 6. Contra data/features.parquet (entrada de la capa de consumo)
    fe = pd.read_parquet(features)
    fe["id_tiempo"] = fe["open_time_ts"].dt.strftime("%Y%m%d%H").astype("int64")
    m = fact.merge(fe, on="id_tiempo", how="outer", indicator=True)
    res.append(chequeo("Mismas horas en la tabla de hechos y en features.parquet",
                       (m["_merge"] != "both").sum(), f"hechos={len(fact)} features={len(fe)}"))
    m = m[m["_merge"] == "both"]
    difs = {}
    for a, b in [("close_paridad", "close"), ("volumen", "volume"), ("desviacion_paridad_x", "desviacion_paridad_y"),
                 ("volumen_relativo_x", "volumen_relativo_y"), ("volatilidad_ventana_x", "volatilidad_ventana_y")]:
        n = (~np.isclose(m[a], m[b], rtol=1e-9, atol=1e-12, equal_nan=True)).sum()
        if n:
            difs[a] = int(n)
    res.append(chequeo("Medidas iguales a features.parquet (close, volumen, desviación, vol. relativo, volatilidad)",
                       sum(difs.values()), str(difs)))
    fuente_mal = (m["id_fuente"].map({1: "USDCUSDT", 2: "BUSDUSDT_proxy"}) != m["fuente_paridad"]).sum()
    sev_mal = (m["severidad"].map(SEVERIDAD_ID) != m["id_severidad"]).sum()
    res.append(chequeo("id_fuente e id_severidad iguales a features.parquet", fuente_mal + sev_mal))
    res.append(chequeo("spread_btc_usdc_usdt fuera de la tabla de hechos (decisión del notebook 07)",
                       int("spread_btc_usdc_usdt" in fact.columns)))

    # --- 7. Contra data/klines_clean (zona procesada)
    kl = pd.read_parquet(klines, columns=["open_time", "close", "volume", "simbolo"])
    kl["simbolo"] = kl["simbolo"].astype(str)
    kl = kl[kl["simbolo"].isin(SIMBOLO_FUENTE.values())]
    kl["id_tiempo"] = pd.to_datetime(kl["open_time"], unit="ms").dt.strftime("%Y%m%d%H").astype("int64")
    f2 = fact.assign(simbolo=fact["id_fuente"].map(SIMBOLO_FUENTE))
    j = f2.merge(kl, on=["simbolo", "id_tiempo"], how="left")
    sin_k = j["close"].isna().sum()
    dist = ((~np.isclose(j["close"], j["close_paridad"], atol=1e-12))
            | (~np.isclose(j["volume"], j["volumen"], rtol=1e-9))).sum() - sin_k
    res.append(chequeo("close y volumen iguales a la vela de klines_clean del símbolo de origen",
                       sin_k + dist, f"sin_vela={sin_k} distintos={dist}"))
    horas_usdc = set(kl.loc[kl["simbolo"] == "USDCUSDT", "id_tiempo"])
    proxy_con_usdc = fact.loc[fact["id_fuente"] == 2, "id_tiempo"].isin(horas_usdc).sum()
    res.append(chequeo("El proxy solo se usa en horas sin USDCUSDT (decisión B.1)", proxy_con_usdc))

    # --- 8. Consulta de prueba recalculada desde los CSV
    t = (fact.merge(dev[["id_evento", "nombre"]].rename(columns={"nombre": "evento"}), on="id_evento")
             .merge(dfu[["id_fuente", "nombre"]].rename(columns={"nombre": "fuente"}), on="id_fuente"))
    q = t.groupby(["evento", "fuente"]).agg(
        horas=("id_tiempo", "size"),
        horas_alerta=("id_severidad", lambda s: int((s == 2).sum())),
        horas_estres=("id_severidad", lambda s: int((s == 3).sum())),
        pct_alerta_o_estres=("en_alerta_o_estres", lambda s: round(100 * s.sum() / len(s), 1)),
        horas_sobre_1pct=("supera_1pct", "sum"),
        desviacion_max=("desviacion_paridad", lambda s: round(s.max(), 4)),
    ).reset_index()
    cmp = q.merge(consulta, on=["evento", "fuente"], how="outer", suffixes=("_calc", "_pub"), indicator=True)
    malas = (cmp["_merge"] != "both").sum()
    for c in ["horas", "horas_alerta", "horas_estres", "pct_alerta_o_estres", "horas_sobre_1pct", "desviacion_max"]:
        malas += (~np.isclose(cmp[f"{c}_calc"], cmp[f"{c}_pub"])).sum()
    res.append(chequeo("consulta_prueba_horas_por_evento_fuente.csv se reproduce desde los CSV", malas))

    huecos = tramos(ts_dt[dt["tiene_dato"] == 0])
    resumen = {
        "filas": {"fact_paridad_hora": len(fact), "dim_tiempo": len(dt), "dim_fuente": len(dfu),
                  "dim_evento": len(dev), "dim_severidad": len(dse)},
        "horas_por_evento": t.groupby("evento").size().to_dict(),
        "horas_por_severidad": fact["id_severidad"].map(dse.set_index("id_severidad")["nivel"]).value_counts().to_dict(),
        "nulos_volatilidad_ventana": int(fact["volatilidad_ventana"].isna().sum()),
    }
    return res, huecos, q, resumen


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--consumo", default="data/consumo")
    p.add_argument("--features", default="data/features.parquet")
    p.add_argument("--klines", default="data/klines_clean")
    args = p.parse_args()

    res, huecos, q, resumen = verificar(Path(args.consumo), Path(args.features), Path(args.klines))
    salida = SALIDA
    salida.mkdir(parents=True, exist_ok=True)

    print(pd.DataFrame(res)[["estado", "fallas", "chequeo"]].to_string(index=False))
    print("\nFilas por tabla:", resumen["filas"])
    print("Horas por evento:", resumen["horas_por_evento"])
    print("Horas por severidad:", resumen["horas_por_severidad"])
    print(f"\nHoras sin dato en dim_tiempo: {huecos['horas'].sum()} en {len(huecos)} tramos")
    print(huecos.to_string(index=False))
    print("\nConsulta de prueba recalculada:")
    print(q.to_string(index=False))

    huecos.to_csv(salida / "huecos_dim_tiempo.csv", index=False)
    q.to_csv(salida / "consulta_prueba_recalculada.csv", index=False)
    with open(salida / "chequeos_consumo.json", "w", encoding="utf-8") as f:
        json.dump({"resumen": resumen, "chequeos": res}, f, ensure_ascii=False, indent=2, default=int)
    print("\nResultados guardados en aportes/adriel/resultados_consumo/")


if __name__ == "__main__":
    main()
