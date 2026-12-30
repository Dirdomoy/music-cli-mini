# music-cli-mini

Минималистичный форк консольного Hi-Res аудиоплеера [noobsera13-hash/music-cli](https://github.com/noobsera13-hash/music-cli) на базе версии **`v0.3.1`** (`ratatui` + `symphonia` + `cpal` / `wasapi` + `rustfft`).

Содержит только базовый минимум без лишних интеграций и Android-клиента:
- Локальная медиатека (FLAC, WAV, ALAC, MP3, OGG, Opus, AAC/M4A, WASAPI Shared/Exclusive)
- YouTube Music и интернет-радио
- **Discord Rich Presence** (портировано из `v0.5.0`) с автоматическим поиском обложек альбомов
- **Windows SMTC** (портировано из `main`): отображение трека и обложки в медиа-виджете Windows 11 / Muelle, управление аппаратными медиа-клавишами и перемоткой из виджета

![music-cli demo](assets/demo.gif)

## Установка на Windows

### PowerShell (одной командой)

```powershell
irm https://raw.githubusercontent.com/Dirdomoy/music-cli-mini/minimal-0.3.1/install.ps1 | iex
```

### CMD (Командная строка)

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -Command "irm https://raw.githubusercontent.com/Dirdomoy/music-cli-mini/minimal-0.3.1/install.ps1 | iex"
```

Либо скачай готовый `music.exe` из раздела [Releases](https://github.com/Dirdomoy/music-cli-mini/releases/latest) и положи его в `%LOCALAPPDATA%\music-cli\music.exe` (добавив эту папку в `PATH`).

После установки запускай из любого терминала:

```sh
music
```

### Сборка из исходников (Windows и Linux)

На Linux понадобятся `rust` (`cargo`), `pkg-config` и заголовочные файлы ALSA (`libasound2-dev` / `alsa-lib-devel` / `alsa-lib`).

```sh
cargo build --release --locked
```

## Discord Rich Presence и обложки

1. Создай приложение в [Discord Developer Portal](https://discord.com/developers/applications) и скопируй **Application ID**.
2. В плеере открой настройки (`O`), в разделе **Discord Rich Presence** укажи `Discord Application ID` и включи `Discord Rich Presence · вкл`.
3. Обложки подтягиваются автоматически:
   - Для **YouTube Music** — напрямую из метаданных трека.
   - Для **локальных файлов и радио** — фоновый поиск через **iTunes Search API**, **Deezer API** и **YouTube Music** (с кэшем в памяти).
   - Для треков без обложки отправляется ключ `music_cli`: при желании загрузи свою иконку с именем `music_cli` в **Discord Developer Portal → Rich Presence → Art Assets**.

## Возможности и основные клавиши

- **Hi-Res локальный звук:** FLAC, WAV, ALAC, MP3, OGG, Opus, AAC/M4A, sinc-ресемплинг (`rubato`), WASAPI Shared + событийный **WASAPI Exclusive** с выбором ЦАП (`O`).
- **Обложки и визуализация:** `ASCII`, `Pixel` (`▀`) и `HD` (Kitty / Sixel / iTerm2), режимы `диск` / `3d ось` / `статика` (`V`), FFT-визуализатор (`E`).
- **Вид плеера (`Tab` / `F`):** Split → Обложка + караоке → Обложка | текст → Чистая обложка (`.lrc`, встроенные теги, автопоиск `lrclib.net`).
- **Стриминг:** YouTube Music (`2`) и интернет-радио (`3`).

| Клавиша | Действие |
|---|---|
| `Space` | Пауза / Пуск |
| `←` / `→` | Перемотка −10с / +10с |
| `N` / `P` | Следующий / Предыдущий трек |
| `Tab` / `F` | Сменить вид плеера · `Esc` возвращает в Split |
| `V` / `G` / `E` | Режим обложки / ASCII → Pixel → HD / визуализатор |
| `1` / `2` / `3` | Локальные / YouTube Music / Радио |
| `/` | Поиск · `S` / `Shift+S` — сортировка · `Z` / `R` — `⇄` / `↻` |
| `O` | Настройки (папка `C`, ЦАП, WASAPI `M`, Discord Rich Presence) |
| `?` / `Q` | Справка / Выход |
