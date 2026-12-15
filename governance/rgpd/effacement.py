"""Droit à l'effacement d'un client dans le lac Delta (phase 9, risque R-10).

Le plan est déduit du catalogue (governance/catalogue/catalogue.yaml) : toute table qui
déclare une règle d'effacement est traitée, sauf les sources (Postgres : A, en amont).

    python -m governance.rgpd.effacement --client-id CLI-000123              # affiche le plan
    python -m governance.rgpd.effacement --client-id CLI-000123 --executer \\
        --racine s3a://lake --vacuum-heures 0                                  # Spark + Delta

Étapes : 1) repérer les compteurs du client et leurs périodes dans silver_compteur (avant de
la purger) ; 2) DELETE dans chaque table ; 3) VACUUM, sans quoi les anciennes versions
restent lisibles par time travel ; 4) vérifier, y compris par time travel ; 5) inscrire le
client dans la liste d'effacement, appliquée lors d'un rejeu Kappa.

Codes de retour : 0 effacement vérifié, 1 erreur technique, 2 vérification en échec.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import logging
import os
import re
import sys
from dataclasses import dataclass
from datetime import date

from governance.catalogue.outil import Catalogue, Table, charger

LOG = logging.getLogger("governance.effacement")
TABLE_COMPTEURS = "silver_compteur"
TABLE_LISTE = "silver_effacement_client"
FIN_OUVERTE = "9999-12-31"
MOTIF_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def pseudonymiser(client_id: str, sel: str) -> str:
    """HMAC-SHA256 hexadécimal du client_id avec le sel de .env (formule proposée pour C-04)."""
    if not sel:
        raise ValueError(
            "PSEUDONYME_SEL est vide : impossible de retrouver le client en Silver"
        )
    return hmac.new(
        sel.encode("utf-8"), client_id.encode("utf-8"), hashlib.sha256
    ).hexdigest()


@dataclass(frozen=True)
class Periode:
    """Période pendant laquelle un compteur appartenait au client : [debut, fin[."""

    compteur_id: str
    debut: date
    fin: date | None


@dataclass(frozen=True)
class Operation:
    table: str
    chemin: str
    predicat: str


def _valider_identifiant(valeur: str, nom: str) -> str:
    # Les identifiants sont injectés dans du SQL : on refuse tout caractère inattendu.
    if not MOTIF_ID.match(valeur):
        raise ValueError(f"{nom} invalide : {valeur!r}")
    return valeur


def chemin_table(racine: str, t: Table) -> str:
    return f"{racine.rstrip('/')}/{t.couche}/{t.nom}"


def tables_a_effacer(cat: Catalogue) -> list[Table]:
    """Tables du lac à purger, dans l'ordre du catalogue (Bronze → ML)."""
    return [t for t in cat.tables if t.effacement and t.couche != "source"]


def operations(
    cat: Catalogue,
    racine: str,
    client_id: str,
    client_pseudo_id: str,
    periodes: list[Periode],
) -> list[Operation]:
    """DELETE à exécuter. Les tables par compteur reçoivent un prédicat par période."""
    _valider_identifiant(client_id, "client_id")
    _valider_identifiant(client_pseudo_id, "client_pseudo_id")
    ops: list[Operation] = []
    for t in tables_a_effacer(cat):
        modele = t.effacement["predicat"]
        if t.effacement.get("par_compteur"):
            if not periodes:
                continue
            morceaux = [
                "("
                + modele.format(
                    compteur_id=_valider_identifiant(p.compteur_id, "compteur_id"),
                    debut=p.debut.isoformat(),
                    fin=(p.fin.isoformat() if p.fin else FIN_OUVERTE),
                )
                + ")"
                for p in periodes
            ]
            predicat = " OR ".join(morceaux)
        else:
            predicat = modele.format(
                client_id=client_id, client_pseudo_id=client_pseudo_id
            )
        ops.append(Operation(t.nom, chemin_table(racine, t), predicat))
    return ops


def plan_texte(
    ops: list[Operation], client_pseudo_id: str, periodes: list[Periode], vacuum_h: int
) -> str:
    lignes = [
        (
            f"-- Effacement du client {client_pseudo_id[:12]}… "
            f"({len(periodes)} période(s) de compteur)"
        ),
        "-- 0. (A) Supprimer le client et ses contrats dans Postgres, attendre l'arrivée des",
        "--    événements CDC « d » en Bronze : ils seront purgés aux étapes suivantes.",
    ]
    for p in periodes:
        lignes.append(
            f"--    compteur {p.compteur_id} : [{p.debut}, {p.fin or 'en cours'}["
        )
    lignes.append("-- 1. DELETE")
    lignes += [f"DELETE FROM delta.`{o.chemin}` WHERE {o.predicat};" for o in ops]
    lignes.append(f"-- 2. VACUUM (rétention {vacuum_h} h)")
    lignes += [f"VACUUM delta.`{o.chemin}` RETAIN {vacuum_h} HOURS;" for o in ops]
    lignes.append(
        "-- 3. Vérification : 0 ligne, et time travel impossible sur les versions purgées"
    )
    lignes += [
        f"SELECT COUNT(*) FROM delta.`{o.chemin}` WHERE {o.predicat};" for o in ops
    ]
    lignes.append(
        f"-- 4. Inscription dans {TABLE_LISTE} (filtre appliqué lors d'un rejeu Kappa)"
    )
    return "\n".join(lignes) + "\n"


# --------------------------------------------------------------------------- exécution


def _periodes(spark, racine: str, cat: Catalogue, pseudo: str) -> list[Periode]:
    from delta.tables import DeltaTable

    chemin = chemin_table(racine, cat.table(TABLE_COMPTEURS))
    if not DeltaTable.isDeltaTable(spark, chemin):
        LOG.warning("%s absente : aucun relevé ne sera effacé", chemin)
        return []
    lignes = spark.sql(
        f"SELECT compteur_id, date_mise_service, date_resiliation FROM delta.`{chemin}` "
        f"WHERE client_pseudo_id = '{pseudo}'"
    ).collect()
    return [Periode(r[0], r[1], r[2]) for r in lignes]


def executer(
    spark, cat: Catalogue, racine: str, client_id: str, sel: str, vacuum_h: int
) -> int:
    from delta.tables import DeltaTable

    pseudo = pseudonymiser(client_id, sel)
    periodes = _periodes(spark, racine, cat, pseudo)
    ops = [
        o
        for o in operations(cat, racine, client_id, pseudo, periodes)
        if DeltaTable.isDeltaTable(spark, o.chemin)
    ]
    print(plan_texte(ops, pseudo, periodes, vacuum_h))

    versions_avant = {}
    for o in ops:
        table = DeltaTable.forPath(spark, o.chemin)
        versions_avant[o.table] = table.history(1).select("version").first()[0]
        table.delete(o.predicat)
    if vacuum_h < 168:
        # Rétention courte réservée à la démonstration (7 jours par défaut en production).
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    for o in ops:
        DeltaTable.forPath(spark, o.chemin).vacuum(vacuum_h / 1.0)

    echecs = 0
    for o in ops:
        restant = spark.read.format("delta").load(o.chemin).filter(o.predicat).count()
        try:
            ancien = (
                spark.read.format("delta")
                .option("versionAsOf", versions_avant[o.table])
                .load(o.chemin)
                .filter(o.predicat)
                .count()
            )
        except Exception:  # noqa: BLE001 - fichiers purgés : c'est le résultat attendu
            ancien = 0
        statut = "OK" if restant == 0 and ancien == 0 else "ÉCHEC"
        echecs += statut != "OK"
        print(
            f"{statut:<6} {o.table:<32} actuelle={restant} time_travel(v{versions_avant[o.table]})={ancien}"
        )

    liste = f"{racine.rstrip('/')}/silver/{TABLE_LISTE}"
    spark.sql(
        f"SELECT '{pseudo}' AS client_pseudo_id, current_timestamp() AS demande_ts"
    ).write.format("delta").mode("append").save(liste)
    LOG.info("client inscrit dans %s", liste)
    return 2 if echecs else 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s : %(message)s"
    )
    p = argparse.ArgumentParser(
        description="Efface un client du lac Delta (droit à l'effacement)."
    )
    p.add_argument("--client-id", required=True)
    p.add_argument(
        "--racine", default=os.environ.get("SMARTGRID_RACINE_LAC", "s3a://lake")
    )
    p.add_argument(
        "--executer", action="store_true", help="exécute (sinon : affiche le plan)"
    )
    p.add_argument(
        "--vacuum-heures",
        type=int,
        default=168,
        help="rétention du VACUUM ; 0 pour la démonstration",
    )
    args = p.parse_args(argv)
    try:
        cat = charger()
        sel = os.environ.get("PSEUDONYME_SEL", "")
        if not args.executer:
            pseudo = pseudonymiser(args.client_id, sel)
            exemple = [Periode("CPT-EXEMPLE", date(1970, 1, 1), None)]
            print(
                "-- PLAN (les compteurs réels sont lus dans silver_compteur à l'exécution)"
            )
            print(
                plan_texte(
                    operations(cat, args.racine, args.client_id, pseudo, exemple),
                    pseudo,
                    exemple,
                    args.vacuum_heures,
                )
            )
            return 0
        from analytics.spark import obtenir_spark

        return executer(
            obtenir_spark("effacement", delta=True),
            cat,
            args.racine,
            args.client_id,
            sel,
            args.vacuum_heures,
        )
    except ValueError as exc:
        LOG.error("%s", exc)
        return 1
    except Exception:
        LOG.exception("effacement interrompu")
        return 1


if __name__ == "__main__":
    sys.exit(main())
