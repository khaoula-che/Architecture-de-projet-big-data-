"""
verifier_gold_iceberg.py - C1 / D45 : le Gold Iceberg est-il identique a l'ancien Gold Parquet ?

A lancer UNE fois, apres build_gold.py, tant que l'ancien dossier data/gold/ (Parquet) existe :
pour chaque table, memes lignes des deux cotes (comparaison exacte, dans les deux sens).

Usage (depuis la racine du depot) :
  python3 climate-project/mesures/migration_iceberg/verifier_gold_iceberg.py
"""
import sys
from pathlib import Path

ICI = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ICI / "gold"))
from build_gold import GOLD, creer_spark, table_gold  # noqa: E402

TABLES = ["episodes", "episodes_experimental", "episodes_methode_b",
          "seuils_stations", "records_stations", "validation_records"]


def main():
    spark = creer_spark()
    ok = True
    for nom in TABLES:
        if not (GOLD / nom).exists():
            print(f"  {nom:<22} ancien Parquet absent : non compare")
            continue
        ancien = spark.read.parquet(str(GOLD / nom))
        nouveau = spark.table(table_gold(nom))
        cols = sorted(ancien.columns)
        if cols != sorted(nouveau.columns):
            print(f"  {nom:<22} KO : colonnes differentes {set(cols) ^ set(nouveau.columns)}")
            ok = False
            continue
        a, n = ancien.select(cols), nouveau.select([nouveau[c].cast(ancien.schema[c].dataType) for c in cols])
        na, nn = a.count(), n.count()
        diff = a.exceptAll(n).count() + n.exceptAll(a).count()
        statut = "OK" if na == nn and diff == 0 else "KO"
        ok = ok and statut == "OK"
        print(f"  {nom:<22} {statut} : Parquet {na} lignes, Iceberg {nn} lignes, {diff} difference(s)")
    spark.stop()
    print("\nGold Iceberg identique au Gold Parquet." if ok else "\nATTENTION : differences trouvees.")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
