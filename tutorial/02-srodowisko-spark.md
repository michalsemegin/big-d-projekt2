# 2. Środowisko: Spark + JupyterLab + Delta Lake

**Cel:** uruchomić JupyterLab na BigData25, utworzyć `SparkSession` działający na YARN, i dociągnąć Delta Lake. Masz dwie platformy do wyboru (tak jak w Projekcie 1) — rozwijaj lokalnie na BigData25, testuj płatny GCP dopiero na końcu.

> **Status tego rozdziału:** częściowo niezweryfikowane — oznaczam wyraźnie, co sprawdziłem (przez odczyt repozytorium `BigDataKJCourses/BigData25` na GitHub), a co musisz sprawdzić empirycznie na swoim kontenerze, bo nie mam do niego dostępu.

## 2.1. Co już jest w BigData25 (sprawdzone)

Repozytorium `BigDataKJCourses/BigData25` (ten sam Docker, którego używałeś w Projekcie 1) ma **wbudowane**:
- Apache Spark **4.0.1** (zmienna `SPARK_VERSION` w Dockerfile workera, `SPARK_HOME=/opt/spark`),
- JupyterLab w obrazie mastera (`pip install jupyterlab ipykernel findspark matplotlib seaborn sqlalchemy`), z portem **8888 już wystawionym** w `docker-compose.yml` (`"8888:8888"`),
- Hadoop 3.4.1, Hive 4.1.0, YARN (porty 8088 — ResourceManager UI, 8188 — Timeline Server, 8042 — NodeManager UI na workerze).

Czyli: **nie musisz nic doinstalowywać**, żeby odpalić JupyterLab i PySpark — to już tam jest.

**Niewbudowane:** Delta Lake — żadna z bibliotek Delta nie jest wspomniana w Dockerfile'ach ani w `docker-compose.yml`. Musisz ją dociągnąć sam, z poziomu notatnika (sekcja 2.4 niżej) — co zresztą jest zgodne z wymogiem projektu, że notatnik ma być "samowystarczalny" przez samodzielne pobieranie z Maven.

## 2.2. Uruchomienie BigData25 i dostęp do JupyterLab

Jeśli masz już sklonowane BigData25 z Projektu 1, użyj tego samego katalogu:

```bash
cd ~/BigData25
docker compose up -d
docker compose ps        # upewnij się, że master i workerzy mają status "running"/"healthy"
```

Wejdź w przeglądarce na `http://localhost:8888` — powinieneś zobaczyć JupyterLab. Jeśli port jest zajęty albo strona się nie ładuje:

```bash
docker compose logs master | grep -i jupyter
```

poszukaj linii z tokenem dostępu (JupyterLab czasem wymaga tokena/hasła przy pierwszym wejściu — token jest w logach).

Zaimportuj szablon notatnika: w JupyterLab, **Upload Files**, wskaż `ApacheSpark-projekt2.ipynb` z Twojego Maca (to działa tak samo jak przesyłanie plików do kontenera w Projekcie 1, patrz `tutorial/08-test-na-gcp.md` tamtego repo, sekcja o przycisku Upload file — ten sam mechanizm w interfejsie Jupytera).

## 2.3. `SparkSession` na YARN — **wymaga sprawdzenia przez Ciebie**

W komórce "Kontekst" (komórka 12 w szablonie) utwórz sesję z jawnym `.master("yarn")`:

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("projekt2-film-views")
    .master("yarn")
    # tu dojdzie konfiguracja Delta Lake (sekcja 2.4)
    .getOrCreate()
)
```

**To, czego nie wiem i musisz sprawdzić sam:** `docker-compose.yml` w BigData25 ustawia `SPARK_MASTER_HOST`, co sugeruje, że domyślnie Spark w tym obrazie jest skonfigurowany do trybu **standalone** (własny master Sparka), nie do zgłaszania aplikacji do YARN. `.master("yarn")` może więc od razu zadziałać (jeśli `HADOOP_CONF_DIR`/`YARN_CONF_DIR` są poprawnie ustawione w kontenerze i wskazują na te same pliki konfiguracyjne, których używał Twój `hadoop jar` w Projekcie 1), albo może rzucić błąd połączenia z ResourceManagerem.

**Jak to sprawdzić:**
```python
spark.sql("SELECT 1 AS test").show()
```
Jeśli to przejdzie bez błędu — wejdź na `http://localhost:8088` (YARN ResourceManager UI) i sprawdź, czy pojawiła się tam aplikacja `projekt2-film-views` ze statusem RUNNING/FINISHED. **To jest jedyny pewny dowód, że faktycznie działasz na YARN**, nie w jakimś innym trybie — sam brak błędu w `.getOrCreate()` tego nie potwierdza.

Jeśli dostaniesz błąd połączenia (np. `Could not find or load... ResourceManager`, `Connection refused` do YARN), sprawdź w kontenerze mastera:
```bash
echo $HADOOP_CONF_DIR
echo $YARN_CONF_DIR
ls $HADOOP_CONF_DIR   # powinno zawierać yarn-site.xml, core-site.xml
```
Jeśli te zmienne nie są ustawione albo wskazują w złe miejsce, musisz je ustawić (w kernelu Jupytera, przed utworzeniem `SparkSession`, np. przez `os.environ["HADOOP_CONF_DIR"] = "/ścieżka"` albo w konfiguracji kernela) tak, żeby wskazywały katalog z `yarn-site.xml`, którego używa Twój klaster Hadoop (ten sam, co w Projekcie 1).

## 2.4. Delta Lake na BigData25 — dociągnięcie z Maven

Nie znam dokładnej wersji Delta Lake kompatybilnej z Spark 4.0.1 w Twoim środowisku (to się zmienia między wydaniami, a dociąganie błędnej wersji po prostu nie zadziała) — **sprawdź to sam**, zamiast ufać "typowej" wersji, którą mógłbym tu zgadnąć:

```bash
pip index versions delta-spark
```

albo sprawdź [stronę wydań Delta Lake](https://docs.delta.io/latest/releases.html) / [PyPI delta-spark](https://pypi.org/project/delta-spark/) pod kątem wersji współpracującej ze Spark 4.0.1.

Zalecany sposób konfiguracji — oficjalny helper `delta-spark`, który sam dobiera zgodne koordynaty Maven zamiast ręcznego wpisywania ich na sztywno:

```bash
# w kontenerze mastera, w środowisku z którego startuje JupyterLab
pip install delta-spark
```

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder
    .appName("projekt2-film-views")
    .master("yarn")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

`configure_spark_with_delta_pip` dopina do sesji `spark.jars.packages` z koordynatami Maven dopasowanymi do zainstalowanej wersji pakietu `delta-spark` — to i tak w tle pobiera jar z Maven (zgodnie z wymogiem projektu), tylko nie musisz ręcznie zgadywać numeru wersji.

**Sprawdź, że to faktycznie działa**, zanim przejdziesz dalej — zapisz i odczytaj testową tabelę Delta:
```python
spark.range(5).write.format("delta").mode("overwrite").saveAsTable("default.test_delta")
spark.sql("SELECT * FROM default.test_delta").show()
```
Jeśli to się uda, masz potwierdzenie, że Delta Lake + Metastore (baza `default`) działają razem, zanim zaczniesz pisać właściwą logikę `mapreduce_DF`/`hive_DF`. Posprzątaj testową tabelę: `spark.sql("DROP TABLE default.test_delta")`.

## 2.5. GCP Managed Spark (Dataproc) — do testu końcowego

Polecenie z opisu projektu (wklej je do komórki markdown "Klaster GCP" w notatniku, nie usuwaj — to wymóg, żeby osoba oceniająca mogła odtworzyć Twoje środowisko):

```bash
export REGION=twoj-region
export CLUSTER_NAME=pbd-cluster
export PROJECT_ID=$(gcloud config get-value project)

gcloud dataproc clusters create ${CLUSTER_NAME} --enable-component-gateway \
--region ${REGION} --subnet default --public-ip-address \
--master-machine-type n2-standard-4 --master-boot-disk-size 50 \
--num-workers 2 --worker-machine-type n2-standard-2 --worker-boot-disk-size 50 \
--initialization-actions=gs://pbd-init/v1/fix-deprecated-props.sh \
--image-version 3.0-debian13 --optional-components JUPYTER,DELTA \
--project ${PROJECT_ID} --max-age=3h
```

Różnice względem BigData25, na które zwróć uwagę:
- Komponent `DELTA` instaluje Delta Lake dopasowane do wersji Sparka w obrazie **automatycznie** — na GCP **nie** potrzebujesz `configure_spark_with_delta_pip`/`pip install delta-spark` (a projekt wymaga notatnika "samowystarczalnego" tylko w kontekście **danej** platformy — nie musisz pisać kodu, który obsługuje obie platformy jednym blokiem `if`, chyba że sam tak wolisz dla wygody przy przełączaniu się między środowiskami).
- `JUPYTER` daje dostęp do JupyterLab przez **Component Gateway** (link w konsoli GCP przy klastrze), nie przez tunel SSH + port lokalny jak w Projekcie 1 dla Airflow — sprawdzisz to w konsoli po utworzeniu klastra.
- Dane wejściowe: zgodnie z ogólnymi wskazówkami projektu, nie kopiuj ich na klaster — czytaj bezpośrednio z zasobnika GCS (`input_dir = "gs://twoj-bucket/projekt2/input"`) albo skopiuj do HDFS klastra (`hadoop fs -cp gs://... /ścieżka`) **przed** uruchomieniem notatnika, nie z poziomu samego notatnika.
- **Pamiętaj usunąć klaster po zakończeniu pracy** (`--max-age=3h` to zabezpieczenie, ale nie polegaj wyłącznie na nim, jeśli test trwa dłużej lub planujesz wrócić do niego później).

## Checkpoint

- [ ] JupyterLab dostępny pod `http://localhost:8888` na BigData25, szablon notatnika wgrany.
- [ ] `SparkSession` z `.master("yarn")` tworzy się bez błędu, a aplikacja faktycznie widoczna w YARN UI (`:8088`) — nie tylko brak wyjątku w Pythonie.
- [ ] Delta Lake skonfigurowane, testowy zapis/odczyt tabeli `default.test_delta` działa, tabela testowa posprzątana.
- [ ] Polecenie tworzące klaster GCP wklejone do komórki markdown notatnika (nawet jeśli jeszcze nie uruchamiałeś klastra GCP).

## Typowe błędy

| Objaw | Przyczyna / naprawa |
|---|---|
| JupyterLab prosi o token, którego nie masz | Sprawdź `docker compose logs master \| grep token` albo `docker compose exec master jupyter server list`. |
| `.master("yarn")` rzuca błąd połączenia z ResourceManagerem | `HADOOP_CONF_DIR`/`YARN_CONF_DIR` nieustawione lub złe w kontenerze — patrz sekcja 2.3. |
| Aplikacja w `.getOrCreate()` się tworzy bez błędu, ale nic nie widać w YARN UI | Prawdopodobnie Spark użył trybu standalone/local mimo `.master("yarn")` w kodzie — sprawdź, czy jakaś zmienna środowiskowa (`SPARK_MASTER` / `spark-defaults.conf`) nie nadpisuje tego ustawienia. |
| `ClassNotFoundException: io.delta...` albo podobne przy pierwszym użyciu `.format("delta")` | Konfiguracja Delta (sekcja 2.4) nie została zastosowana przed `getOrCreate()`, albo wersja `delta-spark` niekompatybilna ze Spark 4.0.1 — sprawdź wersje, zrestartuj kernel po zmianie. |
| Zapis do Metastore (`saveAsTable`) działa raz, a przy drugim uruchomieniu notatnika rzuca błąd "table already exists" | To będzie dokładnie temat rozdziału 4 (powtarzalność etapu Hive) — na razie tylko zanotuj, że samo `mode("overwrite")` nie zawsze wystarcza dla tabel zarejestrowanych w Metastore. |
