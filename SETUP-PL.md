# Przygotowanie środowiska (Fedora + PyCharm/IntelliJ + Claude Code)

## 1. Docker na Fedorze (jednorazowo)

Fedora ma domyślnie Podmana. Do tego projektu zainstaluj oryginalny Docker Engine:

```bash
# usuń ewentualne konflikty (podman-docker / moby-engine)
sudo dnf remove -y podman-docker moby-engine docker docker-client 2>/dev/null

sudo dnf -y install dnf-plugins-core
sudo dnf config-manager addrepo --from-repofile=https://download.docker.com/linux/fedora/docker-ce.repo
sudo dnf install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker $USER      # potem WYLOGUJ się i zaloguj ponownie
docker run --rm hello-world && docker compose version
```

> Na starszej Fedorze (dnf4) druga linia ma postać:
> `sudo dnf config-manager --add-repo https://download.docker.com/linux/fedora/docker-ce.repo`

**SELinux:** bind mounty (`./data:/data`) muszą mieć sufiks `:Z`, inaczej kontener dostanie „Permission denied”.
Jest to wpisane w `CLAUDE.md`, więc agenci o tym wiedzą.

## 2. Claude Code CLI

```bash
curl -fsSL https://claude.ai/install.sh | bash
claude --version        # jeśli "command not found" → otwórz nowy terminal / dodaj ~/.local/bin do PATH
```

Wymagana subskrypcja Claude (Pro/Max/Team/Enterprise) albo konto Claude Console.
Przy pierwszym `claude` otworzy się logowanie w przeglądarce.
Uwaga: praca z kilkoma agentami zużywa dużo limitu. Na Pro rób jeden task na sesję.

## 3. Integracja z JetBrains (PyCharm / IntelliJ)

1. `Settings → Plugins → Marketplace` → zainstaluj **Claude Code [Beta]** → restart IDE.
2. Otwórz folder projektu w IDE.
3. W **terminalu wbudowanym w IDE** (w katalogu głównym projektu) uruchom `claude`. Połączy się z IDE sam.
   Z zewnętrznego terminala połączysz się komendą `/ide`.
4. Od teraz zmiany proponowane przez agenta otwierają się jako diff w IDE i możesz je przejrzeć przed akceptacją.

Aplikacja desktopowa nie jest do tego potrzebna. Całą pracę robisz w IDE.

## 4. Repozytorium

```bash
cd mini-data-platform
cp .env.example .env               # ustaw hasła
git init -b main && git add . && git commit -m "Project skeleton: agent team, CLAUDE.md, docs"
# załóż puste repo na GitHubie, potem:
git remote add origin git@github.com:<login>/mini-data-platform.git && git push -u origin main
```

Folder `reference/` (materiały prowadzącego) jest w `.gitignore`. Agenci go czytają, ale nie trafia na GitHuba.

## 5. Pierwsza sesja – krok po kroku

```text
claude
> Przeczytaj CLAUDE.md i docs/team.md i wypisz dostępnych subagentów z ich rolami.
> /task 1
```

`/task 1` przeprowadza cały cykl z wykładu 2:
analyst → data-modeler → data-architect → data-engineer + devops-engineer → code-reviewer → release.
Agent zatrzyma się **3 razy** i poprosi Cię o akceptację: po specyfikacji, po projekcie i przed merge.
To Ty jesteś „Head of Data”.

Przydatne skróty:

| Co | Jak |
|---|---|
| Tryb planowania (agent tylko planuje, nic nie zmienia) | `Shift+Tab` aż pojawi się *plan mode* |
| Przerwij agenta | `Esc` |
| Wyczyść kontekst przed nowym taskiem | `/clear` |
| Niezależny review gałęzi | `/review 1` |
| Wywołanie konkretnej roli | „Use the data-architect subagent to check Spark/Delta versions” |

## 6. Rytm pracy na każdy task

1. `/clear` → `/task N`
2. Czytaj spec i ADR **zanim** zaakceptujesz. Pytaj „dlaczego?”, bo na obronie to Ty tłumaczysz decyzje.
3. Po buildzie sam odpal: `docker compose ps`, logi, sprawdź dane (Kafka UI / MinIO Console).
4. Gdy agent się pomyli, dopisz to do `docs/agent-log.md` (co zrobił źle i jak to naprawiliście).
5. PR na GitHubie → merge → następny task.

## 7. Kolejność i realne ryzyka

| Task | Najczęstszy problem |
|---|---|
| 2 | Kafka listeners (kontener vs host) i brak konwertera Avro w obrazie Debezium |
| 3 | Konsument Avro musi używać Schema Registry (`confluent-kafka[avro]`) |
| 4 | Zgodność wersji Spark ↔ pakiety; 5-bajtowy nagłówek Confluent przed `from_avro` |
| 5 | `hadoop-aws` musi pasować do Hadoopa w Sparku; checkpointy w MinIO |
| 6 | Kolejność startu (healthchecki), automatyczny bucket i rejestracja konektora |

Jeśli AVRO zablokuje Cię na dłużej niż dzień: poproś architekta o ADR ze zmianą na JSON.
Zadanie dopuszcza „AVRO or JSON”.
