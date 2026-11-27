# CLAUDE.md

Wskazówki dla Claude Code przy pracy w tym repozytorium.

## Stan repozytorium

To jest **Projekt 2** tego samego kursu Big Data co `../projekt/` (Projekt 1) — ten sam zestaw danych **16 "film-views"**, ale przetwarzany wyłącznie **Apache Spark (DataFrame API)** zamiast MapReduce+Hive+Airflow. Zadanie jest logicznie identyczne co do celu przetwarzania (te same dwa etapy, "MapReduce" i "Hive"), ale implementacja to pojedynczy notatnik JupyterLab (Python 3 / PySpark), nie osobne programy.

Autorytatywne źródła wymagań:
- opis projektu wklejony przez użytkownika na początku pracy nad tym repo (zapisany w `tutorial/00-teoria.md` i `tutorial/README.md` w streszczeniu) — pełna treść pochodzi ze strony kursu, sekcja "Apache Spark - opis projektu".
- **cel przetwarzania jest identyczny jak w Projekcie 1** — korzystaj z `../projekt/opisCeluPrzetwarzania.md` (sekcje "Program MapReduce" i "Program Hive") jako specyfikacji logiki biznesowej. Nie kopiuj stamtąd wymogów specyficznych dla MapReduce/Hive (format TextOutputFormat, combiner, `run_mr.sh`/`run_hive.sh`, beeline) — te nie obowiązują w Projekcie 2.
- `../projekt/opisZestawuDanych.md` — schematy `datasource1` i `datasource4` (te same pliki wejściowe co w Projekcie 1).
- `../projekt/kryteriaOceny.md` dotyczy Projektu 1, **nie** tego repo — kryteria oceny Projektu 2 są inne (patrz niżej, 10 punktów cząstkowych, suma 50 pkt).

Hierarchia ważności przy sprzeczności: opis projektu 2, forum kursu, ustalenia z prowadzącym, inne.

## Dwa równoległe tory (analogicznie do Projektu 1 - nie mieszać)

- **Własna implementacja użytkownika**: `ApacheSpark-projekt2.ipynb` w katalogu głównym — to jest **szablon** pobrany z platformy kursu. Użytkownik wypełnia go sam, z pomocą `tutorial/`. **Nie pisz do niego gotowego kodu**, chyba że wyraźnie o to poprosi — wyjaśniaj i pokazuj pseudokod/fragmenty do nauki, podobnie jak w `../projekt/tutorial/implementacja/`.
- **Rozwiązanie referencyjne** (do zweryfikowania i utrzymania przez Claude'a jako klucz odpowiedzi, analogicznie do `../projekt/src/`): planowane, jeszcze nieutworzone w momencie pisania tego pliku (2026-11-27). Gdy powstanie, trzymaj je w osobnym pliku (np. `ApacheSpark-projekt2-REFERENCE.ipynb`) i nie dotykaj go przy zmianach w szablonie użytkownika.
- Ograniczenia w szablonie (patrz `Wprowadzenie` w notatniku): nie wolno zmieniać paragrafów markdown `> Instrukcja wykonania projektu` ani paragrafów code zaczynających się od `# Kod weryfikacji projektu`. Kolejność paragrafów instrukcji jest stała.

## Reguła czystości implementacji (fundamentalna, zero-tolerancji)

Cały projekt musi używać **wyłącznie DataFrame API**:
- Dozwolone: metody obiektów `DataFrame`, `pyspark.sql.functions`, `spark.sql(...)`, `selectExpr`/`expr`, UDF w Pythonie (bo są częścią planu zapytania, wykonywane rozproszenie).
- Zabronione: `collect()`/`toPandas()` + dalsze przetwarzanie w Pythonie/pandas, RDD API (także pośrednio przez `df.rdd`), `pyspark.pandas`.
- Polecenia systemowe (`!hdfs dfs -rm ...`) wolno używać tylko do sprzątania, nigdy do przetwarzania danych.
- Aplikacja musi działać na klastrze z YARN (`SparkSession.builder.master("yarn")`), nie w trybie lokalnym.

Naruszenie tej zasady = 0 punktów za całość, niezależnie od reszty. Pilnuj tego przy każdej sugestii kodu.

## Architektura (te same dwa etapy co Projekt 1, inny silnik)

```
datasource1 (views CSV) -> [Spark DataFrame: mapreduce_DF] -> JSONL /tmp/output1
                                                                    |
datasource4 (films CSV) -----------------------------------> [Spark DataFrame: hive_DF] -> tabela Delta "output" w Metastore (default)
```

- `mapreduce_DF`: grupowanie po `(film_id, platform)` — `total_views`, `avg_watch_time`, `high_rating_count` (rating>=4, puste nie liczone), `countries` (unikalne, `collect_set` — **bez potrzeby ręcznego parsowania** jak w Javie: Spark CSV reader sam poprawnie obsługuje cudzysłowy, w tym kraje z przecinkiem w nazwie). Zapisz też `total_watch_time` (sumę), żeby etap Hive mógł policzyć dokładne średnie ważone — tak jak w wyniku (3) Projektu 1.
- `hive_DF`: złączenie `mapreduce_DF` (odczytanego **ponownie** z `/tmp/output1`, nie tego samego obiektu w pamięci — wymusza to komórka weryfikacyjna szablonu) z `datasource4` po `film_id`; `explode` na `countries` + funkcja okienkowa `PARTITION BY genre` do `unique_countries_count`; `pct_film_watch_time`/`pct_genre_watch_time` liczone z `total_watch_time`/`total_views` (matematyczna tożsamość: średnia z ilorazów na stałym mianowniku = iloraz sum, bo `duration_min` jest stałe dla danego filmu — patrz `tutorial/03-implementacja-mapreduce.md`); filtr `pct_film_watch_time > pct_genre_watch_time`.
- Każde źródło etapu Hive czytane **jednokrotnie** w planie zapytania (weryfikowane przez `hive_DF.explain()` w szablonie) — unikaj wielokrotnych odczytów tego samego DataFrame w różnych gałęziach joinów.

## Środowisko

- **BigData25 (Docker)**: potwierdzone (sprawdzone przez fetch repo `BigDataKJCourses/BigData25`, 2026-11-27): Spark **4.0.1** i JupyterLab już wbudowane w obraz mastera (port 8888), Hadoop 3.4.1, Hive 4.1.0, YARN (porty 8088/8188/8042 wystawione). **Niezweryfikowane**: czy Spark w tym obrazie domyślnie startuje w trybie YARN czy standalone (`SPARK_MASTER_HOST` w compose sugeruje standalone) — w notatniku i tak trzeba jawnie ustawić `.master("yarn")`, ale czy kontener ma gotowe `yarn-site.xml`/`HADOOP_CONF_DIR` widoczne dla Sparka, wymaga sprawdzenia w praktyce. Delta Lake **nie jest** wbudowane — trzeba je dociągnąć z Maven przez konfigurację sesji (`spark.jars.packages`, `io.delta:delta-spark_2.13:<wersja>` dopasowana do Sparka 4.0.1) i ustawić `spark.sql.extensions`/`spark.sql.catalog.spark_catalog` zgodnie z dokumentacją Delta Lake.
- **GCP Managed Spark (Dataproc)**: obraz `3.0-debian13`, komponenty opcjonalne `JUPYTER,DELTA` (Delta Lake instalowane automatycznie w wersji dopasowanej do obrazu — nie trzeba Maven). Przykładowe polecenie tworzenia klastra jest w opisie projektu i ma trafić do komórki markdown notatnika (sekcja "Klaster GCP").
- Zgodnie z ogólnymi wskazówkami kursu: rozwijaj i testuj na próbce danych lokalnie (BigData25), płatną platformę (GCP) uruchamiaj tylko do ostatecznego testu.

## Kryteria oceny Projektu 2 (10 kryteriów, suma 50 pkt — inne niż w Projekcie 1!)

Warunek konieczny (zero-jedynkowy, przed czymkolwiek innym): 100% czystość implementacji (patrz wyżej) + aplikacja na klastrze YARN. Reszta to głównie poprawność obliczeń/kompletności danych na obu etapach (28 pkt), format zapisu (3+4 pkt), separacja źródeł między etapami (3 pkt), pojedynczy odczyt w planie (4 pkt), zgodność schematu (2 pkt), powtarzalność całego notatnika (1 pkt). Pełna tabela: patrz `tutorial/00-teoria.md`.
