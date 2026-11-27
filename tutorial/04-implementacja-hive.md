# 4. Implementacja etapu 2: `hive_DF`

**Cel:** wypełnić komórki szablonu od "Przetwarzanie - etap 2" do zapisu w Delta Lake i odczytu `result_DF`, tworząc `hive_DF` zgodny z sekcją *Program Hive* Twojego zestawu.

Przypomnienie specyfikacji (zestaw 16, film-views): złączenie z `datasource4` po `film_id`; `unique_countries_count` per gatunek (unikalne kraje spośród **wszystkich** wierszy tego gatunku, nie per film); `pct_film_watch_time`/`pct_genre_watch_time` jako udział rzeczywistego czasu oglądania względem długości filmu; filtr `pct_film_watch_time > pct_genre_watch_time`. Wynik: `genre, film_title, total_views, high_rating_count, unique_countries_count, pct_film_watch_time, pct_genre_watch_time`.

## 4.1. Ważne ograniczenie: dwa poziomy grupowania

`mapreduce_DF` jest na poziomie `(film_id, platform)`. Wynik końcowy jest na poziomie `(film_id)` w ramach `genre` (jeden wiersz na film). Musisz więc **najpierw zsumować platformy do poziomu filmu**, zanim policzysz cokolwiek na poziomie gatunku. Nie pomiń tego kroku — łatwo przeoczyć, że trzeba grupować dwa razy (raz w etapie MapReduce, raz tutaj), bo w Projekcie 1 ta granica była wymuszona fizycznie (MapReduce kończyło się na film+platforma, Hive dostawał to jako gotowe dane wejściowe) — w Sparku nic Cię fizycznie nie powstrzyma przed przypadkowym pozostawieniem agregacji na złym poziomie, jeśli nie zaplanujesz tego świadomie.

## 4.2. Złączenie z `datasource4`

```python
films_df = spark.read.csv(f"{input_dir}/datasource4", header=True, inferSchema=True)
joined_df = mapreduce_DF.join(films_df, on="film_id", how="inner")
```

(`mapreduce_DF` tutaj to ten odczytany **z powrotem** z `/tmp/output1` — komórka 32, `# Kod weryfikacji projektu`, już to robi za Ciebie i nadpisuje nazwę `mapreduce_DF` tym odczytanym obiektem. Budujesz dalej na tej zmiennej, nie na oryginalnym `DataFrame` z etapu 1 — to wymusza kryterium 7, "etap Hive nie korzysta z `datasource1` ani pośrednio".)

## 4.3. Agregacja do poziomu filmu (suma po platformach)

Przed złączeniem albo po — ale **przed** liczeniem czegokolwiek per gatunek — zsumuj miary z poziomu `(film_id, platform)` do poziomu `(film_id)`:

- `total_views` per film = suma `total_views` po wszystkich platformach tego filmu,
- `high_rating_count` per film = analogicznie suma,
- `total_watch_time` per film = suma (potrzebna tylko jako krok pośredni do `pct_film_watch_time`, niekoniecznie w wyniku końcowym),
- `countries` per film = **suma unikalnych krajów** po wszystkich platformach — to nie jest proste `sum`, tylko połączenie zbiorów. Zastanów się: czy robisz to przez `explode` na poziomie `(film_id, platform)` i zebranie z powrotem `collect_set` na poziomie `(film_id)`, czy inną metodą z `pyspark.sql.functions` do łączenia tablic (`array_union`, `array_distinct` — sprawdź dokumentację, która pasuje do agregacji grupowej, a która tylko do łączenia dwóch kolumn w jednym wierszu).

## 4.4. `unique_countries_count` per gatunek — funkcja okienkowa

To jest dokładnie przykład z `00-teoria.md`, sekcja 0.5 — ale zwróć uwagę na **poziom**, na którym robisz `explode`: potrzebujesz unikalnych krajów **w całym gatunku**, czyli spośród list `countries` wszystkich filmów tego gatunku, nie tylko jednego filmu. Kolejność kroków:

1. masz `DataFrame` na poziomie filmu, z kolumną `countries` (tablica) i `genre`,
2. `F.explode("countries")` → jeden wiersz na `(film_id, genre, pojedynczy_kraj)`,
3. `Window.partitionBy("genre")` + `F.collect_set("kraj").over(okno)` + `F.size(...)` → liczba unikalnych krajów w tym oknie (czyli w całym gatunku), doklejona do **każdego** wiersza tego gatunku (okno nie redukuje liczby wierszy — to różnica względem `groupBy`).
4. Po doklejeniu `unique_countries_count` do każdego wiersza (poziom: jeden wiersz na kraj na film), musisz **wrócić** do poziomu jednego wiersza na film przed dalszym przetwarzaniem (bo krok 2 rozmnożył wiersze przez `explode`) — np. przez `dropDuplicates` na kolumnach identyfikujących film, albo przez osobne obliczenie tej kolumny i złączenie jej z powrotem do głównego `DataFrame` na poziomie filmu. Przemyśl, która metoda nie narusza kryterium 8 (pojedynczy odczyt źródeł) i kryterium 2/5 (kompletność — bez duplikowania wierszy wynikowych).

## 4.5. `pct_film_watch_time` i `pct_genre_watch_time`

Z Projektu 1 (patrz `../../projekt/CLAUDE.md`, sekcja "Implementation decisions"): to są **średnie z ilorazów na poziomie pojedynczego obejrzenia** (`duration_seconds / (duration_min * 60)`), ale liczone bez dostępu do pojedynczych wierszy `datasource1` (masz tylko zagregowane `total_watch_time`/`total_views` z etapu MapReduce). To działa, bo `duration_min` jest **stałe dla danego filmu** (nie zmienia się między wierszami `datasource1` tego samego filmu) — więc:

```
średnia z (duration_seconds_i / (duration_min * 60))  dla wszystkich i
  = (suma duration_seconds_i) / (duration_min * 60 * liczba_wierszy)
  = total_watch_time / (duration_min * 60 * total_views)
```

— ponieważ mianownik jest stały, **średnia ilorazów = iloraz sum**. Bez tej tożsamości matematycznej nie dałoby się tego policzyć z samych zagregowanych danych — to jest dokładnie powód, dla którego etap MapReduce przekazuje dalej `total_watch_time`, a nie tylko gotową `avg_watch_time`.

`pct_film_watch_time` = `total_watch_time (per film) / (duration_min * 60 * total_views (per film))`.

`pct_genre_watch_time` = średnia wartości `pct_film_watch_time` po wszystkich filmach danego gatunku — znowu funkcja okienkowa, `F.avg("pct_film_watch_time").over(Window.partitionBy("genre"))`, analogicznie do `unique_countries_count`, ale bez potrzeby `explode` (tu liczysz średnią bezpośrednio na poziomie filmu, nie kraju).

## 4.6. Filtr i wybór kolumn wynikowych

Po doliczeniu `pct_film_watch_time` i `pct_genre_watch_time` (obie kolumny na każdym wierszu filmu, dzięki oknu), odfiltruj: `F.col("pct_film_watch_time") > F.col("pct_genre_watch_time")`. Na końcu `select(...)` dokładnie wymaganych kolumn, z nazwami zgodnymi ze specyfikacją: `genre, film_title, total_views, high_rating_count, unique_countries_count, pct_film_watch_time, pct_genre_watch_time`.

## 4.7. Weryfikacja pojedynczego odczytu (`hive_DF.explain()`, komórka 37)

Przeczytaj wypisany plan fizyczny. Szukaj węzłów skanowania źródeł (`FileScan json`, `FileScan csv` lub podobne, zależnie od wersji Sparka). Dla każdego z dwóch źródeł (`mapreduce_DF` z `/tmp/output1`, `films_df` z `datasource4`) powinien pojawić się **dokładnie jeden** taki węzeł. Jeśli zobaczysz dwa skany tego samego źródła — to znak, że np. policzyłeś coś w osobnym `DataFrame` wywodzącym się z tego samego źródła i złączyłeś go z powrotem z oryginałem (samo-join), zamiast dodać kolumnę przez `withColumn`/okno na tym samym obiekcie. Przemyśl krok z sekcji 4.4 pod tym kątem — to najbardziej prawdopodobne miejsce na przypadkowe podwójne odczytanie.

## 4.8. Zapis jako tabela Delta w Metastore + powtarzalność

```python
spark.sql("DROP TABLE IF EXISTS default.output")
hive_DF.write.format("delta").mode("overwrite").saveAsTable("default.output")
```

**Dlaczego `DROP TABLE IF EXISTS`, a nie tylko `mode("overwrite")`:** instrukcja w szablonie (komórka 38) ostrzega wprost, że poprzednie efekty "mogą istnieć na wielu poziomach" — definicja tabeli w Metastore **i** katalog z jej danymi na dysku/HDFS to dwie osobne rzeczy. `saveAsTable` z `mode("overwrite")` zwykle obsługuje oba poziomy poprawnie dla tabel zarządzanych (managed) w tej samej lokalizacji, ale jeśli kiedykolwiek zmienisz **schemat** kolumn między uruchomieniami (np. w trakcie dopracowywania notatnika), sam `overwrite` może rzucić błąd niezgodności schematu z istniejącą tabelą Delta. `DROP TABLE IF EXISTS` przed zapisem to najprostszy sposób, żeby to wykluczyć — ale **zweryfikuj empirycznie** na swoim środowisku, czy jest potrzebny, czy `mode("overwrite")` już wystarcza (odpal notatnik dwa razy pod rząd, ze zmianą jakiejś kolumny między uruchomieniami, i zobacz, co się psuje bez `DROP TABLE`).

## 4.9. Odczyt `result_DF` i sortowanie (komórki 44–50)

```python
result_DF = spark.read.table("default.output")
```

(`spark.table("default.output")` to skrót na to samo). Odczyt **z Metastore**, nie z obiektu `hive_DF` w pamięci — analogicznie do wymuszonego odczytu `df_mr` w etapie 1, to potwierdza, że dane faktycznie trafiły do trwałej tabeli, nie tylko istnieją w planie Sparka. Komórka 48: posortuj rosnąco po wszystkich wymaganych atrybutach wyniku, w kolejności z opisu zestawu — tak samo jak przy `df_mr`.

## Checkpoint

- [ ] `hive_DF` ma dokładnie kolumny wynikowe z nazwami zgodnymi ze specyfikacją, w jednym wierszu na film (nie na film+platforma, nie na film+kraj).
- [ ] `unique_countries_count` liczone per **gatunek**, nie per film (sprawdź na przykładzie: dwa różne filmy tego samego gatunku powinny mieć **tę samą** wartość `unique_countries_count`).
- [ ] `pct_film_watch_time`/`pct_genre_watch_time` liczone przez tożsamość suma/suma, nie przez błędne uśrednianie już uśrednionych wartości z poziomu platformy.
- [ ] `hive_DF.explain()` pokazuje po jednym skanie na źródło.
- [ ] Tabela `default.output` istnieje po zapisie, widoczna w zupełnie nowej sesji Sparka (`spark.sql("SHOW TABLES IN default").show()`).
- [ ] Dwa uruchomienia notatnika pod rząd (od początku do końca) dają ten sam wynik bez błędów.

## Typowe błędy

| Objaw | Przyczyna / naprawa |
|---|---|
| `unique_countries_count` różni się między filmami tego samego gatunku | `Window.partitionBy` prawdopodobnie na złej kolumnie (np. `film_id` zamiast `genre`), albo `explode` i okno policzone przed złączeniem z gatunkiem. |
| `hive_DF.explain()` pokazuje dwa skany tego samego źródła | Patrz sekcja 4.7 — prawdopodobny samo-join zamiast `withColumn`/okna na tym samym obiekcie. |
| `pct_film_watch_time` wygląda na wartości dużo różniące się od tego, co liczyłeś w Projekcie 1 dla tych samych danych | Sprawdź jednostki: `duration_min` trzeba pomnożyć przez 60, żeby porównać z `duration_seconds` — pomyłka jednostek to klasyczny błąd tu. |
| `saveAsTable` rzuca błąd przy drugim uruchomieniu | Brak `DROP TABLE IF EXISTS` albo niezgodność schematu ze starą wersją tabeli — patrz sekcja 4.8. |
| Wynik ma więcej wierszy niż oczekiwana liczba filmów spełniających filtr | Prawdopodobnie `explode` z sekcji 4.4 nie został odwrócony (`dropDuplicates`/ponowne złączenie) przed finalnym `select` — wynik wciąż jest rozmnożony po liczbie krajów. |
