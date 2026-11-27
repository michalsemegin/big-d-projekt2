# 1. Przygotowanie repozytorium

**Cel:** założyć git dla `projekt2/`, analogicznie do tego, jak zrobiłeś to dla `projekt/` w Projekcie 1 (`01-git-i-github.md` tamtego samouczka). Nie opisuję tu GitHuba od zera — znasz to już z Projektu 1, to tylko krótka checklista dla tego konkretnego repo.

## 1.1. Dlaczego osobne repo, a nie podkatalog w `projekt/`

`projekt2/` to inny projekt kursu, z inną historią commitów, innym cyklem oddawania i innymi kryteriami oceny — trzymanie go osobno od `projekt/` (Projekt 1) odzwierciedla to, że to dwa niezależne zadania, nawet jeśli dotyczą tego samego zestawu danych.

## 1.2. Co już jest w katalogu

```
projekt2/
├── CLAUDE.md
├── ApacheSpark-projekt2.ipynb
└── tutorial/
    ├── README.md
    ├── 00-teoria.md
    └── 01-przygotowanie-repo.md   (ten plik)
```

## 1.3. Kroki

1. Zainicjuj repozytorium:
   ```bash
   cd ~/Desktop/big_d/projekt2
   git init
   ```

2. `.gitignore` — przynajmniej to, czego nie chcesz commitować (dane wejściowe, jeśli kiedykolwiek wylądują lokalnie w tym katalogu; artefakty Jupytera; pliki systemowe macOS):
   ```
   .DS_Store
   input/
   .ipynb_checkpoints/
   __pycache__/
   ```

3. `.gitattributes` — tak jak w Projekcie 1, wymuś LF na plikach tekstowych, które mogłyby trafić na klaster Linux (na razie głównie na wypadek, gdybyś dodał jakiś skrypt pomocniczy — notatnik `.ipynb` to JSON, końce linii wewnątrz niego nie mają praktycznego znaczenia, ale nie zaszkodzi być spójnym):
   ```
   *.sh text eol=lf
   *.py text eol=lf
   ```

4. Pierwszy commit:
   ```bash
   git add CLAUDE.md ApacheSpark-projekt2.ipynb tutorial/ .gitignore .gitattributes
   git commit -m "Add project template and tutorial skeleton for Apache Spark project"
   ```

5. Załóż repozytorium na GitHubie (tak jak w Projekcie 1) i podepnij zdalne repo:
   ```bash
   git remote add origin <adres z GitHub>
   git branch -M main
   git push -u origin main
   ```

## 1.4. Po co jest `CLAUDE.md`

To plik, który czyta Claude Code na początku każdej rozmowy w tym katalogu — opisuje stan projektu, co jest zweryfikowane, a co nie, i twarde zasady (czystość implementacji, dwa równoległe tory: Twoja implementacja vs. rozwiązanie referencyjne). Dzięki niemu nie trzeba za każdym razem od nowa tłumaczyć kontekstu — podobnie jak `../projekt/CLAUDE.md` działa dla Projektu 1. Nie musisz go edytować ręcznie — aktualizujemy go razem w miarę postępu, podobnie jak przy Projekcie 1.

## Checkpoint

- [ ] `git init` wykonany, pierwszy commit zawiera `CLAUDE.md`, notatnik-szablon i `tutorial/`.
- [ ] Repozytorium na GitHubie utworzone i podpięte (`git remote -v` pokazuje `origin`).
- [ ] `git push` się udał, widzisz pliki na GitHubie.

## Typowe błędy

| Objaw | Przyczyna / naprawa |
|---|---|
| `fatal: not a git repository` przy `git add` | Jesteś w złym katalogu albo zapomniałeś `git init`. Sprawdź `pwd` i `ls -la .git`. |
| Notatnik `.ipynb` robi się "brudny" w diffach po każdym uruchomieniu (zmieniają się same metadane/liczniki wykonania komórek) | Normalne dla Jupytera — commituj świadomie, po zakończeniu pracy, nie po każdym uruchomieniu pojedynczej komórki. Jeśli przeszkadza, można skonfigurować `nbstripout` później, ale nie jest to wymagane. |
