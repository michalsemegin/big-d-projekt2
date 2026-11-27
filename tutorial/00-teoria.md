# 0. Teoria: Apache Spark DataFrame API dla tego projektu

**Cel:** zrozumieć na tyle Sparka, żeby świadomie pisać `mapreduce_DF` i `hive_DF`, wiedzieć dlaczego kod jest "czysty" albo nie, i umieć czytać `explain()`.

## 0.1. Czym różni się Spark od MapReduce/Hive, które już znasz

W Projekcie 1 pisałeś **ręcznie** trzy etapy przetwarzania (mapper, combiner, reducer) i ręcznie decydowałeś, co jest kluczem, co wartością, jak dzielić dane na splity. W Hive pisałeś **deklaratywny SQL**, a silnik (Tez/MapReduce pod spodem) sam układał plan wykonania.

Spark DataFrame API jest **też deklaratywny**, bliżej Hive niż Javowego MapReduce — piszesz *co* chcesz policzyć (`groupBy`, `agg`, `join`, `withColumn`), a nie *jak* to rozdzielić na mappery/reducery. Różnica względem Hive: piszesz to w Pythonie, jako operacje na obiekcie `DataFrame`, zamiast w czystym SQL-u (choć `spark.sql(...)` też jest dostępne i dozwolone).

**Najważniejsza konsekwencja:** nie ma tu osobnego "combinera" do zaimplementowania (jak w kryteriach M06/M07 Projektu 1) — Spark **sam** decyduje o częściowej agregacji przed shuffle (tzw. partial aggregation), o ile używasz standardowych funkcji agregujących (`sum`, `count`, `avg`, `collect_set` itp.) z `pyspark.sql.functions`, a nie własnej logiki w Pythonie operującej na zebranych danych.

## 0.2. Leniwa ewaluacja (lazy evaluation) i plan zapytania

Operacje na `DataFrame` (`select`, `filter`, `groupBy`, `join`, `withColumn`...) **nie wykonują się od razu**. Budują **plan logiczny** — graf transformacji. Dopiero **akcja** (`show()`, `count()`, `write.json(...)`, `collect()`) uruchamia faktyczne przetwarzanie — Spark optymalizuje cały zbudowany plan naraz (silnik Catalyst) i dopiero wtedy wykonuje.

To ma znaczenie praktyczne dla tego projektu:
- `hive_DF.explain()` (komórka weryfikacyjna w szablonie) pokazuje **plan fizyczny** — możesz nim sprawdzić, czy dane źródłowe są czytane raz czy wielokrotnie (kryterium 8). Szukaj w planie, ile razy pojawia się węzeł `FileScan` / `Scan` dla tego samego źródła. Jeśli to samo źródło (np. `mapreduce_DF` wczytane z `/tmp/output1`) pojawia się w planie **dwa razy** — to znak, że np. odwołałeś się do niego w dwóch niezależnych gałęziach złączenia zamiast policzyć raz i użyć wyniku dwukrotnie (przez referencję do tego samego obiektu `DataFrame`, nie przez ponowne `spark.read...`).
- `collect()`/`toPandas()` to **akcje**, które ściągają dane do sterownika (driver) jako zwykłe struktury Pythona — stąd zakaz dalszego przetwarzania ich w pętli/pandas: to już nie jest rozproszone przetwarzanie Sparka, tylko zwykły Python na jednej maszynie.

## 0.3. `DataFrame` a schemat i typy

`DataFrame` ma schemat (nazwy kolumn + typy), widoczny przez `df.printSchema()`. Wczytując CSV, warto jawnie ustawić `header=True` i albo `inferSchema=True`, albo (solidniej, powtarzalnie) własny `schema=StructType([...])`, żeby typy (np. `rating` jako `IntegerType`, `duration_seconds` jako `IntegerType`/`LongType`) nie zależały od zgadywania przez Sparka na próbce danych.

**Dobra wiadomość względem Projektu 1:** Spark CSV reader poprawnie obsługuje pola w cudzysłowie zawierające przecinki (np. kraj `"Virgin Islands, U.S."`) **bez żadnego dodatkowego kodu** — to dokładnie ten problem, który w Javie wymagał własnego `CsvLine`/parsera. Tu wystarczy, że CSV jest poprawnie sformatowany (domyślne ustawienia `spark.read.csv` już to ogarniają).

## 0.4. Grupowanie i agregacje: `groupBy().agg(...)`

Odpowiednik `GROUP BY` z Hive / klucza+reducera z MapReduce:

```python
from pyspark.sql import functions as F

result = source_df.groupBy("kolumna_a", "kolumna_b").agg(
    F.count("*").alias("liczba"),
    F.sum("wartosc").alias("suma"),
    F.collect_set("kraj").alias("unikalne_kraje"),
)
```

Kluczowe funkcje z `pyspark.sql.functions` przydatne w tym projekcie:
- `F.count("*")` / `F.count(kolumna)` — liczność (uwaga: `count(kolumna)` pomija `NULL`, `count("*")` liczy wszystkie wiersze grupy).
- `F.sum(...)`, `F.avg(...)` — standardowe agregaty; **dla miar typu "średnia, którą trzeba będzie dalej łączyć w kolejnym etapie"** (tak jak `avg_watch_time` w wyniku pośrednim) pamiętaj o tej samej zasadzie co w MapReduce: jeśli kolejny etap (tu: `hive_DF`) musi policzyć średnią *ważoną* na wyższym poziomie grupowania (per film, nie per film+platforma), potrzebujesz przekazać dalej **sumę i liczność**, nie gotową średnią — stąd w wyniku (3) jest też `total_watch_time`.
- `F.when(warunek, wartość).otherwise(wartość)` — logika warunkowa (np. `high_rating_count`: licz tylko gdy `rating >= 4`, pomijając `NULL`).
- `F.collect_set(kolumna)` — zbiór unikalnych wartości w grupie (zwraca tablicę/`array`) — naturalny odpowiednik Twojego ręcznego `;`-separated stringa z `COUNTRY_SEP` w Javie, tylko że Spark robi to za Ciebie i przechowuje jako prawdziwą tablicę, nie string do sparsowania później.
- `F.explode(kolumna_array)` — odwrotność `collect_set`: rozbija tablicę na osobne wiersze (jeden wiersz na element) — odpowiednik `LATERAL VIEW EXPLODE` z Hive.

## 0.5. Funkcje okienkowe (`Window`)

Odpowiednik `OVER (PARTITION BY ... ORDER BY ...)` z Hive — liczysz agregat "w kontekście grupy", ale **bez** redukowania liczby wierszy (w przeciwieństwie do `groupBy`, który spłaszcza grupę do jednego wiersza):

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

w = Window.partitionBy("genre")
df = df.withColumn("srednia_w_gatunku", F.avg("miara").over(w))
```

Dla `unique_countries_count` per gatunek (musisz najpierw mieć wiersze na poziomie pojedynczego kraju — po `explode` — a potem policzyć unikalność w oknie partycjonowanym po `genre`):

```python
w_genre = Window.partitionBy("genre")
df = df.withColumn("unique_countries_count", F.size(F.collect_set("country").over(w_genre)))
```

(`collect_set(...).over(window)` działa — w przeciwieństwie do `countDistinct`, którego Spark **nie pozwala** użyć bezpośrednio jako funkcji okienkowej; stąd kombinacja `collect_set` + `size`, dokładnie ta sama sztuczka co w `hive.hql` z Projektu 1.)

## 0.6. Złączenia (`join`)

```python
joined = a_df.join(b_df, on="film_id", how="inner")
```

Pamiętaj o parametrze `how` — domyślne `"inner"` pasuje tu (potrzebujesz tylko filmów, które mają dopasowanie w słowniku), ale świadomie go zapisuj, nie polegaj na domyślnej wartości bez zastanowienia.

## 0.7. Zapis: JSON Lines i Delta Lake

- `df.write.mode("overwrite").json(sciezka)` — zapis jako JSON Lines (jeden obiekt JSON na linię, w wielu plikach `part-*.json` w katalogu). `mode("overwrite")` sam usuwa poprzednią zawartość katalogu — to realizuje wymóg "usuń efekty poprzednich uruchomień" dla etapu 1. Nie musisz ręcznie `hdfs dfs -rm` przed zapisem, **ale uważaj**: polecenie z opisu projektu wspomina, że "może być potrzebne" usunięcie efektów na **wielu poziomach** — dla Delta Lake/Metastore (etap 2) samo `mode("overwrite")` na zapisie **może nie wystarczyć**, jeśli zmienia się np. nazwa/struktura tabeli, patrz rozdział 4.
- Tabela Delta w Metastore: `df.write.format("delta").mode("overwrite").saveAsTable("default.output")` — to tworzy (lub nadpisuje) tabelę `output` w bazie `default`, zarejestrowaną w Metastore (czyli widoczną przez `spark.sql("SELECT * FROM default.output")` w zupełnie nowej sesji, nie tylko w pamięci bieżącego `DataFrame`). Szczegóły obsługi "poprzednich uruchomień" (czy wystarczy `mode("overwrite")`, czy trzeba osobno `DROP TABLE`) — patrz rozdział 4.

## 0.8. Czystość implementacji — granica, której nie wolno przekroczyć

To jest **warunek konieczny** całego projektu (0 pkt za całość przy naruszeniu), więc traktuj to jako twardą zasadę, nie sugestię:

| Dozwolone | Zabronione |
|---|---|
| metody `DataFrame` (`select`, `filter`, `groupBy`, `join`, `withColumn`, `agg`...) | `df.collect()` / `df.toPandas()` + dalsze przetwarzanie w pętli/pandas |
| `pyspark.sql.functions` (`F.sum`, `F.when`, `F.explode`...) | RDD API, w tym pośrednio przez `df.rdd` |
| `spark.sql("SELECT ...")`, `df.selectExpr(...)`, `F.expr(...)` | `pyspark.pandas` (Pandas API on Spark) |
| UDF w Pythonie (`@udf` / `F.udf(...)`) — część planu zapytania, wykonywane rozproszenie | polecenia systemowe (`!...`) używane do *przetwarzania* danych (do sprzątania plików — OK) |

**Pułapka, na którą łatwo wpaść nieświadomie:** użycie `.show()` czy `.count()` do "podejrzenia" danych w trakcie pisania notatnika jest OK (to akcje, nie naruszają czystości same w sobie), ale jeśli zaczniesz np. robić `lista = df.collect()`, a potem `for row in lista: ...` żeby policzyć coś w Pythonie zamiast przez `groupBy`/`agg` — to jest naruszenie, nawet jeśli wynik końcowy wygląda poprawnie. Jeśli nie wiesz, po której stronie granicy jest jakiś mechanizm — pytanie na forum kursu jest tu wyraźnie zalecane przez prowadzącego.

## 0.9. Pełna tabela kryteriów oceny (10 punktów cząstkowych, suma 50 pkt)

| # | Kryterium | Punkty |
|---|---|---|
| — | **Warunek konieczny:** 100% czystość implementacji + aplikacja na klastrze YARN | 0 (ale całość = 0 pkt przy niespełnieniu) |
| 1 | Poprawność obliczeń etapu "MapReduce" (klucze grupowania, miary, warunki) | 10 |
| 2 | Kompletność danych etapu "MapReduce" (wszystkie i tylko wymagane wiersze) | 5 |
| 3 | Wynik etapu "MapReduce" zapisany w `/tmp/output1` jako JSON Lines | 3 |
| 4 | Poprawność obliczeń etapu "Hive" (powiązanie danych, miary, ranking) | 13 |
| 5 | Kompletność danych etapu "Hive" | 5 |
| 6 | Wynik etapu "Hive" jako tabela Delta Lake `output` zarejestrowana w Metastore | 4 |
| 7 | Etap "Hive" nie korzysta z `datasource1` (ani bezpośrednio, ani pośrednio) | 3 |
| 8 | Każde źródło etapu "Hive" odczytane jednokrotnie w planie zapytania | 4 |
| 9 | Schemat wyniku etapu "Hive" zgodny ze specyfikacją; wynik "MapReduce" kompatybilny z etapem "Hive" | 2 |
| 10 | Notatnik wykonuje się bez błędów od początku do końca, powtarzalnie, z tym samym wynikiem | 1 |

Zwróć uwagę na wagi: kryterium 1 (10 pkt) i kryterium 4 (13 pkt) to prawie połowa puli — poprawność obliczeń jest tu ważniejsza niż w Projekcie 1 relatywnie do reszty. Kryterium 8 (pojedynczy odczyt) jest **sprawdzane automatycznie** przez `hive_DF.explain()` wbudowane w szablon — nie da się tego "zgadnąć", trzeba faktycznie przeczytać plan i upewnić się, że każde źródło (tabela `mapreduce_DF` odczytana z JSON, `datasource4`) pojawia się w nim raz.
