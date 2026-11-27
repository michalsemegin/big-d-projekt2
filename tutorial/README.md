# Samouczek: Projekt 2 – Apache Spark, zestaw 16 „film-views”

Ten samouczek prowadzi przez implementację Projektu 2 — tego samego zestawu danych i tego samego celu przetwarzania co Projekt 1, ale wyłącznie w Apache Spark (DataFrame API), w pojedynczym notatniku JupyterLab.

> **Punkt wyjścia:** masz już za sobą Projekt 1 (MapReduce Classic + Hive + Airflow) dla tego samego zestawu. Ten samouczek **nie tłumaczy od zera**, co oznacza `total_views`, `avg_watch_time` czy `pct_genre_watch_time` — zakłada, że znasz specyfikację z `../../projekt/opisCeluPrzetwarzania.md`. Skupia się na tym, **jak ten sam cel osiągnąć w Spark DataFrame API**, czym różni się to od MapReduce/Hive, i na praktyce PySpark (nowej dla Ciebie).

| # | Plik | Co robisz |
|---|------|-----------|
| 0 | [00-teoria.md](00-teoria.md) | Teoria Sparka potrzebna do tego projektu: DataFrame API, leniwa ewaluacja, plan zapytania, okna, Delta Lake, Metastore — oraz pełne kryteria oceny |
| 1 | [01-przygotowanie-repo.md](01-przygotowanie-repo.md) | Zakładasz repozytorium git dla tego projektu (analogicznie do Projektu 1) |
| 2 | [02-srodowisko-spark.md](02-srodowisko-spark.md) | Przygotowujesz BigData25 pod Sparka + JupyterLab + Delta Lake, oraz polecenie na klaster GCP |
| 3 | [03-implementacja-mapreduce.md](03-implementacja-mapreduce.md) | Implementujesz etap 1 („MapReduce” w Sparku) — `mapreduce_DF` |
| 4 | [04-implementacja-hive.md](04-implementacja-hive.md) | Implementujesz etap 2 („Hive” w Sparku) — `hive_DF`, zapis Delta Lake, Metastore |

Kolejne etapy (weryfikacja na pełnych danych, test na GCP, rozwiązanie referencyjne jako klucz odpowiedzi) dopiszemy, gdy dojdziesz do tego punktu — podobnie jak rozbudowywaliśmy samouczek Projektu 1 w miarę postępu.

## Co już wiadomo, a co wymaga sprawdzenia

| Element | Status |
|---|---|
| Cel przetwarzania (logika biznesowa) | **Znany i zweryfikowany** — identyczny jak w Projekcie 1, patrz `../../projekt/opisCeluPrzetwarzania.md` i `tools/reference.py` tamtego repo jako niezależny wzorzec liczbowy |
| BigData25: Spark 4.0.1 + JupyterLab wbudowane w obraz mastera | **Potwierdzone** (sprawdzone w repozytorium `BigDataKJCourses/BigData25` na GitHub, 2026-11-27) |
| BigData25: czy Spark domyślnie startuje w trybie YARN | **Niezweryfikowane** — `docker-compose.yml` sugeruje tryb standalone (`SPARK_MASTER_HOST`); wymaga sprawdzenia w kontenerze |
| BigData25: Delta Lake | **Niewbudowane** — trzeba dociągnąć z Maven w samym notatniku (szczegóły w rozdziale 2) |
| GCP Dataproc: Delta Lake przez komponent `DELTA` | Zgodnie z opisem projektu — nie testowane przeze mnie bezpośrednio |
| Implementacja notatnika (Twoja) | Nie rozpoczęta |
| Rozwiązanie referencyjne (klucz odpowiedzi) | Nie rozpoczęte — zaplanowane jako osobny plik, gdy dojdziemy do etapu weryfikacji |

## Struktura repozytorium (docelowa)

```
projekt2/
├── CLAUDE.md                      wskazówki dla Claude Code w tym repo
├── ApacheSpark-projekt2.ipynb     Twoja implementacja (szablon kursu, wypełniasz sam)
├── tutorial/                      ten samouczek
└── (później) ApacheSpark-projekt2-REFERENCE.ipynb   rozwiązanie referencyjne, klucz odpowiedzi
```
