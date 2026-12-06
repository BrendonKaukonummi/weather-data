# Lakehouse-tyylinen dataputki ja Power BI -raportti

Tämän vapaa-ajalla toteutetun projektin tavoitteena oli rakentaa Bronze-Silver-Gold -tyylinen dataputki käyttäen julkista säädataa (Open-Meteo) ja mallintaa tulokset Power BI -analytiikkaa varten.

Tavoiteena oli oppia lisää Lakehouse-tyylisistä dataratkaisuista ja Medallion-arkkitehtuurista lokaalisti ja ilmaiseksi, sekä kerrata ja kehittää omaa Power BI -osaamista.

## Arkkitehtuuri

1. Bronze-taso: Raakadata + metatiedot (JSON). API-vastaukset tallennetaan sellaisenaan ingested_at-aikaleimalla.
2. Silver-taso: Skeeman purku, tyyppimuunnokset, validointi ja deduplikointi (Parquet). Poistaa päällekkäiset havainnot säilyttäen tuoreimman ingested_at-arvon.
3. Gold-taso: Tähtimalli (Parquet). Erottaa dimensiot ja faktat kokonaislukuavaimilla.
4. Power BI: Yksisuuntaiset 1:* -suhteet, DAX-mittarit ja lyhyet raportit.

## Projektin rakenne
```
├── data/
│   ├── bronze/                   # Raaka JSON-data
│   ├── silver/                   # Puhdistettu data
│   └── gold/                     # Tähtimalli-taulut
├── tests/
│   └── test_weather_pipeline.py
├── ingest_open_meteo_bronze.py
├── transform_bronze_to_silver.py
├── transform_silver_to_gold.py
├── run_pipeline.py               # Pääskripti lokituksella ja virheenkäsittelyllä
└── README.md
```
## Asennus ja ajo

Asenna riippuvuudet:

```bash
pip install pandas pyarrow requests pytest
```

Aja koko dataputki:

```bash
python run_pipeline.py --log-file logs/pipeline.log
```

Aja yksikkötestit:

```bash
pytest -v
```

## Power BI -raportti (tulossa)

Raportti rakentuu kahdesta näkymästä:

1. Säätilanne ja trendit
2. Datan laatu ja eheys

## To Do:

* Dataputken ajastaminen GitHub Actionsilla
* Power BI -raportin viimeistely

Kehittäjä: Brendon Kaukonummi - 2026
