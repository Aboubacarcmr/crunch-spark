"""Analyse des pages vues de Wikipédia française avec l'API RDD."""

import re
import sys

from pyspark.sql import SparkSession


PROJETS_GARDES = {"fr", "fr.m"}
FORMAT_JOUR = re.compile(r"^\d{8}$")


def lire_ligne(ligne):
    """Retourne (titre, vues) pour une ligne utile, sinon None."""
    champs = ligne.split()
    if len(champs) != 4:
        return None

    projet, titre, vues, _ = champs
    if projet not in PROJETS_GARDES or titre == "-" or ":" in titre:
        return None

    try:
        return titre, int(vues)
    except ValueError:
        return None


def afficher_resultats(pages_vues):
    """Calcule et affiche les quatre réponses demandées dans le TP."""
    q1 = pages_vues.keys().distinct().count()
    q2 = pages_vues.values().sum()

    top_10 = (
        pages_vues.reduceByKey(lambda gauche, droite: gauche + droite)
        .takeOrdered(10, key=lambda element: (-element[1], element[0]))
    )

    vues_par_nombre_de_mots = (
        pages_vues.map(lambda element: (len(element[0].split("_")), element[1]))
        .reduceByKey(lambda gauche, droite: gauche + droite)
        .sortByKey()
        .collect()
    )

    print(f"Q1 - Pages distinctes vues : {q1}")
    print(f"Q2 - Nombre total de vues : {q2}")

    print("Q3 - Les 10 articles les plus vus :")
    for rang, (titre, vues) in enumerate(top_10, start=1):
        print(f"  {rang:>2}. {titre} : {vues}")

    print("Q4 - Vues par nombre de mots dans le titre :")
    for nombre_de_mots, vues in vues_par_nombre_de_mots:
        print(f"  {nombre_de_mots} mot(s) : {vues}")


def main():
    if len(sys.argv) != 2 or not FORMAT_JOUR.fullmatch(sys.argv[1]):
        sys.exit("Utilisation : spark-submit ... pages_fr.py AAAAMMJJ")

    jour = sys.argv[1]
    chemin = f"/work/data/pageviews/{jour}/pageviews-{jour}-*.gz"

    spark = SparkSession.builder.appName(f"pages-fr-{jour}").getOrCreate()
    sc = spark.sparkContext

    try:
        pages_vues = sc.textFile(chemin).map(lire_ligne).filter(lambda element: element is not None)
        afficher_resultats(pages_vues)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
