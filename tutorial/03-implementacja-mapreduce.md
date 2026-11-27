# 3. Implementacja etapu 1: `mapreduce_DF`

**Cel:** wypełnić komórki szablonu od "Dane źródłowe" do "Zapis nowych wyników" (etap "MapReduce"), tworząc `mapreduce_DF` zgodny z sekcją *Program MapReduce* Twojego zestawu (`../../projekt/opisCeluPrzetwarzania.md`).

Przypomnienie specyfikacji (zestaw 16, film-views): grupowanie po `(film_id, platform)`, miary `total_views`, `avg_watch_time` (sekundy, z `duration_seconds`), `high_rating_count` (`rating >= 4`, puste `rating` nie liczone), `countries` (unikalna lista). Dodatkowo (decyzja z Projektu 1, nadal aktualna): `total_watch_time` jako suma, żeby etap Hive mógł policzyć dokładne średnie ważone.

## 3.1. Komórki "Dane źródłowe" (14–16)

Wczytaj `datasource1` jako `DataFrame`. Użyj zmiennej `input_dir` (nie wpisuj ścieżki na sztywno — to jest ocenianie, kryterium "parametryzacja" obowiązuje tu analogicznie jak w Projekcie 1, choć nie jest osobno punktowane, to dobra praktyka i ułatwi Ci testy na próbce vs. pełnych danych):

```python
views_df = spark.read.csv(f"{input_dir}/datasource1", header=True, inferSchema=True)
```

**Zastanów się, zanim zaakceptujesz `inferSchema=True` na stałe:** Spark zgaduje typy na podstawie próbki danych — dla pola `rating` (które bywa puste) i `duration_seconds` upewnij się po wczytaniu (`views_df.printSchema()`), że typy są liczbowe (`int`/`double`), a nie `string`. Jeśli zgadywanie zawiedzie (np. przez puste wartości `rating` w pierwszych wierszach próbki), rozważ jawny `schema=StructType([...])` — bardziej przewidywalne i szybsze (Spark nie musi czytać danych dwa razy: raz żeby zgadnąć schemat, raz żeby wczytać).

Nazwij ten `DataFrame` czytelnie (wymóg projektu: "nazwy czytelnie odnoszące się do zawartości") — `views_df` jest OK, ale dobierz coś, co Tobie samemu będzie jednoznaczne w dalszym kodzie.

## 3.2. Komórki "Przetwarzanie" (18–19)

To jest sedno etapu. Potrzebujesz:

1. **Flaga/warunek dla `high_rating_count`** — policz warunkowo, tylko gdy `rating` nie jest puste i `>= 4`. Pomyśl, jaka funkcja z `pyspark.sql.functions` pozwala na logikę warunkową w agregacie (patrz `00-teoria.md`, sekcja 0.4 — `F.when(...).otherwise(...)`, w połączeniu z `F.sum(...)` dla policzenia ilu wierszy spełnia warunek).

   Pułapka: `rating >= 4` dla pustego `rating` (NULL w Sparku) **nie zwróci `True` ani `False`, tylko `NULL`** — SQL/Spark ma trójwartościową logikę. Sprawdź w praktyce, czy Twój warunek poprawnie *wyklucza* `NULL`-e, zamiast zakładać, że tak jest (np. policz `views_df.filter(F.col("rating").isNull()).count()` i porównaj liczbę wierszy przed i po Twoim warunku).

2. **`avg_watch_time`** — bezpośrednio `F.avg("duration_seconds")`. Pamiętaj, że to jest wartość dla tego konkretnego poziomu grupowania (`film_id, platform`) — etapowi Hive proponujesz dalej **sumę** (`total_watch_time`) i **liczność** (`total_views`), nie tę średnią samą w sobie, żeby można było policzyć średnią ważoną na wyższym poziomie (per film, przez wszystkie platformy).

3. **`countries`** — `F.collect_set("country")`. To od razu daje unikalną tablicę, bez potrzeby żadnego ręcznego rozdzielania/scalania jak w Javie.

4. **Grupowanie** — `groupBy("film_id", "platform")`, a następnie `.agg(...)` ze wszystkimi powyższymi, z `.alias(...)` na każdej kolumnie wynikowej zgodnie z wymaganymi nazwami atrybutów.

Szkielet (uzupełnij brakujące części):

```python
mapreduce_DF = (
    views_df
    .groupBy("film_id", "platform")
    .agg(
        F.count("*").alias("total_views"),
        F.avg("duration_seconds").alias("avg_watch_time"),
        F.sum( ... ).alias("high_rating_count"),      # warunek na "rating"
        F.collect_set("country").alias("countries"),
        F.sum("duration_seconds").alias("total_watch_time"),
    )
)
```

## 3.3. Komórki "Usunięcie poprzednich wyników" i "Zapis nowych wyników" (21–22, 24–25)

**Usunięcie:** `/tmp/output1` to katalog HDFS. Polecenie systemowe (`!hdfs dfs -rm -r -f /tmp/output1`) jest tu dozwolone — to sprzątanie, nie przetwarzanie danych — ale pomyśl, czy nie prościej jest polegać na trybie zapisu DataFrame (patrz niżej), żeby nie duplikować logiki "usuń jeśli istnieje" w dwóch miejscach.

**Zapis:** `.write.mode("overwrite").json("/tmp/output1")` — `mode("overwrite")` samo usuwa poprzednią zawartość katalogu przed zapisem nowej, więc osobne `!hdfs dfs -rm` może być zbędne (ale instrukcja w szablonie wyraźnie przewiduje osobne paragrafy na usunięcie i zapis — zdecyduj, czy w paragrafie "usunięcie" zostawiasz jawne czyszczenie dla czytelności/bezpieczeństwa, czy faktyczną pracę robi `overwrite`, a ten paragraf zostaje świadomie pusty/komentarzem wyjaśniającym dlaczego).

**Uwaga o formacie JSON Lines:** `collect_set` daje kolumnę typu `array<string>` — sprawdź po zapisie (`df_mr.show(5, False)` z komórki weryfikacyjnej 29), że `countries` serializuje się jako tablica JSON (`["Poland","Germany"]`), nie jako string. To powinno zadziałać automatycznie, ale zweryfikuj, nie zakładaj.

## 3.4. Weryfikacja (komórki 26–30, nie dotykaj ich treści)

Szablon sam odczytuje zapisany wynik z powrotem (`spark.read.json("/tmp/output1")`) do `df_mr` — to **celowe wymuszenie**, że etap Hive będzie pracował na realnie zapisanych danych, nie na obiekcie w pamięci, zgodnie z wymogiem "etap Hive korzysta z wyniku etapu MapReduce odczytanego ponownie z katalogu". Twoje zadanie w komórce 28: `df_mr = df_mr.orderBy(...)` — posortuj rosnąco po wszystkich wymaganych atrybutach wyniku, w kolejności z opisu zestawu (to **nie zmienia** poprawności danych, tylko ułatwia porównanie z wzorcem przy ręcznym oglądaniu `.show()`).

Po `df_mr.show(10, False)` i `df_mr.count()` — porównaj ręcznie (na próbce danych) z `python3 ../../projekt/tools/reference.py --compare3 <input> <katalog>` **jeśli** uda Ci się dopasować format (reference.py oczekuje konkretnego formatu tekstowego z Projektu 1 — na razie potraktuj to jako punkt odniesienia liczbowy: liczba grup, przykładowe wartości, nie jako gotowe narzędzie 1:1 kompatybilne z JSON Lines). Dokładne dopasowanie narzędzia weryfikującego do tego projektu zrobimy, gdy dojdziesz do testów na pełnych danych.

## Checkpoint

- [ ] `views_df` ma poprawne typy kolumn (`printSchema()`), zwłaszcza `rating` i `duration_seconds`.
- [ ] `mapreduce_DF` ma dokładnie kolumny: `film_id, platform, total_views, avg_watch_time, high_rating_count, countries, total_watch_time` (nazwy zgodne ze specyfikacją).
- [ ] `high_rating_count` poprawnie pomija puste `rating` (zweryfikowane osobnym sprawdzeniem, nie założeniem).
- [ ] Zapis do `/tmp/output1` jako JSON Lines, powtarzalny (dwa uruchomienia pod rząd notatnika od tego miejsca nie psują się nawzajem).
- [ ] `df_mr` (odczytany z powrotem) ma tę samą liczbę wierszy i te same wartości co `mapreduce_DF` przed zapisem — zapis/odczyt nic nie zgubił ani nie zmienił typów w nieoczekiwany sposób.

## Typowe błędy

| Objaw | Przyczyna / naprawa |
|---|---|
| `high_rating_count` wygląda na zawyżone/zaniżone | Sprawdź trójwartościową logikę `NULL` w warunku `rating >= 4` (sekcja 3.2, punkt 1). |
| `countries` w JSON wygląda jak jeden długi string zamiast tablicy | Prawdopodobnie użyto `F.concat_ws(...)` zamiast `F.collect_set(...)` — wróć do tablicy, nie sklejaj ręcznie. |
| Liczba grup w `mapreduce_DF` różni się od oczekiwanej (np. inna niż w Projekcie 1 dla tych samych danych) | Sprawdź `groupBy` — dokładnie dwie kolumny (`film_id`, `platform`), nie więcej, nie mniej; sprawdź też czy `views_df` nie ma duplikatów nagłówka (Spark `header=True` powinien to obsłużyć poprawnie dla wielu plików w katalogu, ale zweryfikuj `views_df.count()` względem oczekiwanej liczby wierszy danych + brak nagłówków w danych). |
| Błąd przy zapisie "path already exists" | `mode("overwrite")` nie zostało ustawione, albo literówka w trybie zapisu. |
