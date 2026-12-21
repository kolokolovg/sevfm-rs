// Copyright 2026 Gleb Kolokolov
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! sevfm — настольный плеер онлайн-радио «Говорит Севастополь»
//! на Rust + Slint.
//!
//! По умолчанию открывается окно (кнопки «Играть»/«Стоп», станция,
//! статус, трек); кнопка «Т» открывает панель текста песни. Флаг
//! `--headless` сохраняет CLI-поведение: тракт
//! сразу, статусы и эфир в stderr. Позиционный аргумент — URL потока
//! (без него — станция по умолчанию). Остановка: «Стоп»; полный выход
//! — «Выход» из трея, закрытие окна (без трея), Ctrl+C (SIGINT) или
//! SIGTERM — код 0 в течение секунды. При живом трее закрытие окна
//! скрывает его, не останавливая воспроизведение.

// GUI-подсистема Windows-бинаря: без атрибута rust собирает консольную
// подсистему, и рядом с окном плеера открывается терминал (баг win-сборки
// 0.1.1). В headless-режиме консоль возвращается аттачем к родителю —
// attach_console_for_headless ниже.
#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use sevfm::cover::{CoverImage, CoverReply, Covers, clear_cover_cache};
use sevfm::icy::TrackInfo;
use sevfm::lyrics::{Lyrics, LyricsReply, clear_lyrics_cache};
use sevfm::net::{PlaybackStatus, playback_status};
use sevfm::session::{PlayerSession, SessionHandle, SessionOutcome};
use sevfm::tray::TraySnapshot;
use sevfm::ui::{
    LyricsSlot, PlayerView, STATIONS, StatusKind as UiStatusKind, SwitchPlan, TrackSlot, UiState,
    cycle_station, lyrics_slot_for_track, parse_args, station_index_for, switch_plan,
};
use sevfm::{redact_url, sanitize_multiline_display, say};

slint::include_modules!();

// MPRIS — только Linux (design D4 add-tray): D-Bus-поток с командами
// в общий event loop; прочие платформы собираются без него.
#[cfg(target_os = "linux")]
mod mpris_service;

/// Интервал опроса сессии (poll-таймер окна и цикл статусов headless) —
/// тот же ритм, что такт воркера сессии.
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Код выхода при ошибке запуска тракта или сбое живого цикла
/// (спека: 0 — штатная остановка, 2 — неуспех).
const EXIT_FAILURE: i32 = 2;
/// Успешный выход (в т.ч. утилитный запуск `--clear-cache`).
const EXIT_SUCCESS: i32 = 0;
/// Сторожевая граница join воркера после выхода из цикла событий:
/// закрытие окна и сигнал обязаны давать код 0 ≤ 1 с (спека player-ui).
const JOIN_DEADLINE: Duration = Duration::from_secs(1);
/// Ожидание пробы среды трея (находка ревью hunter): у zbus нет
/// таймаута handshake — «чёрная дыра» в адресе шины не должна вешать
/// старт UI дольше этого срока.
const TRAY_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// Индикатор состояния окна (design D3 redesign-hero-window): lib не
/// зависит от Slint, поэтому вид живёт в `sevfm::ui`, а здесь —
/// отображение на сгенерированный enum окна.
fn window_status_kind(kind: UiStatusKind) -> StatusKind {
    match kind {
        UiStatusKind::Playing => StatusKind::Playing,
        UiStatusKind::Waiting => StatusKind::Waiting,
        UiStatusKind::Stopped => StatusKind::Stopped,
    }
}

/// Печать эфира с дедупликацией (design D5 фазы ICY, headless-режим):
/// станция — один раз при первом появлении, трек — при каждой смене.
struct NowPlayingPrinter {
    station_shown: bool,
    last_track: Option<TrackInfo>,
}

impl NowPlayingPrinter {
    fn new() -> Self {
        Self {
            station_shown: false,
            last_track: None,
        }
    }

    fn poll(&mut self, station: &Option<String>, track: &Option<TrackInfo>) {
        if !self.station_shown
            && let Some(station) = station
        {
            say(&format!("станция: {station}"));
            self.station_shown = true;
        }
        // None-трек — «нет данных», не переход: печать только на смену
        // реального трека.
        if track != &self.last_track
            && let Some(track) = track
        {
            say(&format!("сейчас в эфире: {}", track.display()));
            self.last_track = Some(track.clone());
        }
    }
}

/// Связка окна и сессий (design D3/D4 add-player-ui): живёт под
/// `Arc<Mutex>` — её трогают poll-таймер, callback'и окна и обработчик
/// сигнала, все секции короткие.
struct UiBinding {
    url: String,
    process_stop: Arc<AtomicBool>,
    session: Option<SessionHandle>,
    view: PlayerView,
    /// Сервис обложек (design D5/D6 add-album-art): подписка на смены
    /// трека и сбор ответов — из poll-таймера, инвалидация — на «Играть».
    covers: Covers,
    /// Сервис текстов (change add-lyrics-panel, design D4): тот же
    /// каркас подписки, что у обложек.
    lyrics: Lyrics,
    /// Панель текста открыта (спека player-ui «Кнопка „Т" текста
    /// песни»): состояние держит связка — единый владелец данных окна.
    panel_open: bool,
    /// Отложенный автозапуск переключённого эфира (change
    /// add-station-switcher): взводится переключателем при живой сессии,
    /// доедает poll-такт при открытом гейте can-play; «Играть» и «Стоп»
    /// его гасят — ручная команда сильнее автозапуска.
    pending_play: bool,
}

impl UiBinding {
    fn new(url: String, process_stop: Arc<AtomicBool>) -> Self {
        Self {
            url,
            process_stop,
            session: None,
            view: PlayerView::new(),
            covers: Covers::start(),
            lyrics: Lyrics::start(),
            panel_open: false,
            pending_play: false,
        }
    }
}

/// Сборка изображения Slint из декодированной обложки (design D7):
/// RGB-буфер из lib → `SharedPixelBuffer` → `Image`. Живёт в bin —
/// lib от Slint не зависит.
fn slint_cover(image: &CoverImage) -> slint::Image {
    let mut buffer = slint::SharedPixelBuffer::<slint::Rgb8Pixel>::new(image.width, image.height);
    buffer.make_mut_bytes().copy_from_slice(&image.pixels);
    slint::Image::from_rgb8(buffer)
}

/// Разделяемая связка для таймера и обработчиков.
type SharedUiBinding = Arc<Mutex<UiBinding>>;

/// Команда «Играть» (design D2 add-tray): общий код кнопки окна, меню
/// трея и MPRIS — все источники зовут одну функцию. Новая сессия —
/// только из «Остановлено» (гейт can-play отпускает кнопку по факту
/// завершения воркера, teardown ~100–300 мс: следующая сессия стартует
/// только на мёртвом воркере — без гонки за аудиоустройство); здесь же
/// защита от команды, опередившей таймер.
fn command_play(binding: &SharedUiBinding, window: &PlayerWindow) {
    // Отравленный замок не глушит команду (находка ревью hunter):
    // паника под замком уже напечатана хуком, данные связки пригодны
    // и из отравленного состояния — как в teardown.
    let mut ui = binding
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // Ручное «Играть» сильнее отложенного автозапуска переключателя
    // (change add-station-switcher): в т.ч. поглощает уже
    // consumируемый pending — двойной старт невозможен, гейт ниже.
    ui.pending_play = false;
    if ui
        .session
        .as_ref()
        .is_some_and(|session| session.is_running())
    {
        return;
    }
    // Мёртвый воркер прошлой сессии: подбираем поток (мгновенно).
    if let Some(mut old) = ui.session.take() {
        old.join();
    }
    // Заглушка берётся у окна в момент команды: держать Image в
    // межпоточных замыканиях нельзя (не Send), а окно живёт, пока
    // жив цикл событий.
    let placeholder_cover = window.get_placeholder_cover();
    match PlayerSession::start(ui.url.clone(), ui.process_stop.clone()) {
        Ok(session) => {
            say("играть: запуск сессии");
            ui.session = Some(session);
            ui.view.reset();
            // Поля прошлой сессии не имеют отношения к новой:
            // статус и гейты обновит ближайший poll-такт.
            // Имя встроенного эфира — сразу (change add-station-switcher):
            // титул до icy-name не врёт чужим именем; пользовательский
            // URL — пусто (fallback разметки).
            window.set_station(builtin_station_name(&ui.url).into());
            window.set_artist("".into());
            window.set_track_title("".into());
            window.set_error("".into());
            // Обложка тоже: гасим незавершённый поиск прошлой
            // сессии и показываем заглушку до первого трека.
            ui.covers.invalidate();
            // Текст — симметрично (change add-lyrics-panel): гасим поиск
            // и панель прошлой сессии (спека player-ui: остановка
            // закрывает панель, новый старт без неё).
            ui.lyrics.invalidate();
            ui.panel_open = false;
            window.set_panel_open(false);
            window.set_can_lyrics(false);
            window.set_lyrics("".into());
            window.set_lyrics_source("".into());
            // Источник гасим вместе с обложкой (design D6
            // add-cover-source-watermark): иначе плашка прошлой сессии
            // «залипла» бы на заглушке до первого трека.
            window.set_cover(placeholder_cover);
            window.set_cover_source("".into());
        }
        Err(e) => {
            // Поля прошлой сессии не переживают неудачный старт:
            // трек и обложка погашены, плашка ошибки — не поверх чужого
            // трека (находка ревью hunter).
            window.set_station(builtin_station_name(&ui.url).into());
            window.set_artist("".into());
            window.set_track_title("".into());
            window.set_error(format!("не удалось запустить поток чтения: {e}").into());
            ui.covers.invalidate();
            // Текст — вместе с обложкой (change add-lyrics-panel).
            ui.lyrics.invalidate();
            ui.panel_open = false;
            window.set_panel_open(false);
            window.set_can_lyrics(false);
            window.set_lyrics("".into());
            window.set_lyrics_source("".into());
            // Источник — вместе с обложкой (design D6
            // add-cover-source-watermark).
            window.set_cover(placeholder_cover);
            window.set_cover_source("".into());
        }
    }
}

/// Запись слота текста в окно (change add-lyrics-panel, спека player-ui
/// «Кнопка „Т" текста песни»): активная кнопка и содержимое — только у
/// найденного текста; Searching гасит содержимое до результата, Missing
/// (текста у трека нет) закрывает и панель — иначе открытая пустая
/// панель с неактивной кнопкой «Т» несводима пользователем (находка
/// приёмки 5.3: «логично было бы свернуть это окно»).
fn set_lyrics_view(ui: &mut UiBinding, window: &PlayerWindow, slot: &LyricsSlot) {
    match slot {
        LyricsSlot::Found { text, source } => {
            window.set_can_lyrics(true);
            // Сетевой текст — через sanitize_display (политика lib.rs,
            // находка security-ревью): bidi/управляющие символы из ответа
            // LrcLib не должны переупорядочивать строки панели — симметрия
            // с тултипом трея и метаданными MPRIS.
            window.set_lyrics(sanitize_multiline_display(text).into());
            // Плашка источника — строго вместе с текстом: иначе при смене
            // трека имя прошлого источника «залипло» бы (симметрия пары
            // обложка/источник design D6 add-cover-source-watermark).
            window.set_lyrics_source(source.clone().unwrap_or_default().into());
        }
        LyricsSlot::Searching => {
            window.set_can_lyrics(false);
            window.set_lyrics("".into());
            window.set_lyrics_source("".into());
        }
        LyricsSlot::Missing => {
            window.set_can_lyrics(false);
            window.set_lyrics("".into());
            window.set_lyrics_source("".into());
            if ui.panel_open {
                ui.panel_open = false;
                window.set_panel_open(false);
            }
        }
    }
}

/// Переключение панели текста (спека player-ui «Кнопка „Т" текста
/// песни»): Slint не зовёт callback выключенной кнопки — гейт can-lyrics
/// уже отфильтровал; состояние панели держит связка.
fn command_toggle_panel(binding: &SharedUiBinding, window: &PlayerWindow) {
    let mut ui = binding
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    ui.panel_open = !ui.panel_open;
    window.set_panel_open(ui.panel_open);
}

/// Команда «Стоп» (design D2 add-tray): флаг остановки сессии — воркер
/// глушит вывод и освобождает устройство за такт опроса, статус уходит
/// в «Остановлено» по факту завершения воркера (ближайший poll-такт).
fn command_stop(binding: &SharedUiBinding) {
    // «Стоп» сильнее отложенного автозапуска переключателя (change
    // add-station-switcher): пользователь попросил тишину.
    let mut ui = binding
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    ui.pending_play = false;
    if let Some(session) = ui.session.as_ref() {
        say("стоп: остановка сессии");
        session.stop();
    }
}

/// Next/Previous из аплета MPRIS (change add-mpris-station-cycling):
/// кольцевой шаг от текущего эфира и тот же хендлер, что у сегмента
/// окна, — одна политика переключения на оба источника.
fn command_cycle_station(binding: &SharedUiBinding, window: &PlayerWindow, dir: i32) {
    let current = station_index_for(
        binding
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .url
            .as_str(),
    );
    let target = cycle_station(current, dir, STATIONS.len());
    command_switch_station(binding, window, target);
}

/// Имя встроенного эфира для титула и заглушки до icy-name (change
/// add-station-switcher): пользовательский URL — пусто (fallback
/// разметки).
fn builtin_station_name(url: &str) -> &'static str {
    let idx = station_index_for(url);
    if idx >= 0 {
        STATIONS[idx as usize].name
    } else {
        ""
    }
}

/// Переключение эфира сегментом (change add-station-switcher): политика
/// — в чистой `switch_plan`; хендлер исполняет. Активный эфир — no-op;
/// живая сессия — мгновенный сброс отображения (правила новой сессии
/// из command_play), stop и отложенный автозапуск; остановленный плеер —
/// только выбор, звук не запускается (спека player-ui «Переключатель
/// эфиров»).
fn command_switch_station(binding: &SharedUiBinding, window: &PlayerWindow, requested: i32) {
    if requested < 0 || requested as usize >= STATIONS.len() {
        return;
    }
    let mut ui = binding
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let active = station_index_for(&ui.url);
    let running = ui
        .session
        .as_ref()
        .is_some_and(|session| session.is_running());
    match switch_plan(active, requested, running) {
        SwitchPlan::Noop => {}
        SwitchPlan::SelectOnly => {
            ui.url = STATIONS[requested as usize].url.to_string();
            window.set_station_index(requested);
        }
        SwitchPlan::StopAndAutoPlay => {
            ui.url = STATIONS[requested as usize].url.to_string();
            window.set_station_index(requested);
            ui.pending_play = true;
            // Отображение новой сессии — сразу, не по факту teardown;
            // сбросы повторяют command_play (спека: правила новой сессии).
            window.set_station(builtin_station_name(&ui.url).into());
            window.set_artist("".into());
            window.set_track_title("".into());
            window.set_error("".into());
            ui.covers.invalidate();
            ui.lyrics.invalidate();
            ui.panel_open = false;
            window.set_panel_open(false);
            window.set_can_lyrics(false);
            window.set_lyrics("".into());
            window.set_lyrics_source("".into());
            // Заглушка берётся в момент команды: держать Image в
            // межпоточных замыканиях нельзя (не Send) — здесь поток свой.
            let placeholder_cover = window.get_placeholder_cover();
            window.set_cover(placeholder_cover);
            window.set_cover_source("".into());
            if let Some(session) = ui.session.as_ref() {
                session.stop();
            }
        }
    }
}

/// Переключение видимости окна (design D2 add-tray): пункт меню и ЛКМ
/// по значку; воспроизведение не трогают.
fn command_toggle_window(window: &PlayerWindow) {
    if window.window().is_visible() {
        let _ = window.window().hide();
    } else {
        let _ = window.show();
    }
}

/// PlayPause MPRIS (design D2): живой поток не паузится — активная
/// сессия останавливается, остановленная запускается. Только Linux:
/// единственный источник PlayPause — MPRIS-поток.
#[cfg(target_os = "linux")]
fn command_play_pause(binding: &SharedUiBinding, window: &PlayerWindow) {
    // Отравленный замок не глушит команду (как в command_play/stop).
    let running = binding
        .lock()
        .map(|ui| {
            ui.session
                .as_ref()
                .is_some_and(|session| session.is_running())
        })
        .unwrap_or_else(|poisoned| {
            poisoned
                .into_inner()
                .session
                .as_ref()
                .is_some_and(|session| session.is_running())
        });
    if running {
        command_stop(binding);
    } else {
        command_play(binding, window);
    }
}

/// Полный выход (design D5): «Выход» из трея и MPRIS Quit идут тем же
/// путём, что сигнал, — teardown после цикла событий.
fn command_quit() {
    let _ = slint::quit_event_loop();
}

/// Команды внешних источников в event loop (design D2): кнопки окна,
/// меню трея и MPRIS исполняют одни хендлеры; вариант нужен только
/// MPRIS (его поток — не поток цикла событий) — платформа с MPRIS.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
enum UiCommand {
    Play,
    Stop,
    PlayPause,
    Raise,
    Quit,
    NextStation,
    PreviousStation,
}

#[cfg(target_os = "linux")]
impl UiCommand {
    /// Исполнение в главном потоке (внутри цикла событий).
    fn run(self, binding: &SharedUiBinding, window: &PlayerWindow) {
        match self {
            UiCommand::Play => command_play(binding, window),
            UiCommand::Stop => command_stop(binding),
            UiCommand::PlayPause => command_play_pause(binding, window),
            UiCommand::Raise => {
                let _ = window.show();
            }
            UiCommand::Quit => command_quit(),
            UiCommand::NextStation => command_cycle_station(binding, window, 1),
            UiCommand::PreviousStation => command_cycle_station(binding, window, -1),
        }
    }
}

/// Планирование команды в цикл событий из любого потока (design D2;
/// паттерн ctrlc-обработчика). `Weak` и связка — Send, окно живёт,
/// пока жив цикл. Ошибка доставки (находка ревью) — в лог: молчать о
/// потерянной команде хуже шума teardown.
#[cfg(target_os = "linux")]
fn spawn_ui_command(
    command: UiCommand,
    binding: &SharedUiBinding,
    weak: slint::Weak<PlayerWindow>,
) {
    let binding = binding.clone();
    if let Err(e) = slint::invoke_from_event_loop(move || {
        if let Some(window) = weak.upgrade() {
            command.run(&binding, &window);
        }
    }) {
        say(&format!("mpris: команда не доставлена в цикл событий: {e}"));
    }
}

/// Проба среды трея (design D3, находки ревью): недостаточно живой
/// шины — нужен и SNI-хост (`org.kde.StatusNotifierWatcher`), иначе
/// значок некому показать (GNOME без расширения), а close-to-tray
/// прячет окно «в никуда» (спека system-tray «Деградация»). Проба —
/// ранняя диагностика с причиной в логе; ошибки `PlayerTray::new()`
/// остаются второй линией защиты. Трейд-офф: автозапуск раньше панели
/// получает отказ на всю сессию — принято (design). Сама проверка идёт
/// в отдельном потоке с таймаутом: у zbus нет таймаута handshake, и
/// «чёрная дыра» в адресе шины не должна вешать старт UI — SIGINT её
/// не прерывает (находка ревью hunter).
#[cfg(target_os = "linux")]
fn tray_environment() -> Option<&'static str> {
    let (probe_tx, probe_rx) = std::sync::mpsc::channel::<Option<&'static str>>();
    let probe = std::thread::Builder::new()
        .name("tray-probe".into())
        .spawn(move || {
            let result = mpris_server::zbus::block_on(async {
                let connection = match mpris_server::zbus::Connection::session().await {
                    Ok(connection) => connection,
                    Err(_) => return Some("нет шины D-Bus сессии"),
                };
                let watcher = connection
                    .call_method(
                        Some("org.freedesktop.DBus"),
                        "/org/freedesktop/DBus",
                        Some("org.freedesktop.DBus"),
                        "NameHasOwner",
                        &"org.kde.StatusNotifierWatcher",
                    )
                    .await;
                let hosted = watcher
                    .ok()
                    .and_then(|reply| reply.body().deserialize::<bool>().ok())
                    .unwrap_or(false);
                if hosted {
                    None
                } else {
                    Some("нет SNI-хоста (org.kde.StatusNotifierWatcher)")
                }
            });
            let _ = probe_tx.send(result);
        });
    let Ok(probe) = probe else {
        return Some("поток пробы трея не запущен");
    };
    // Поток отвязан: зависшая проба приберёт выход процесса.
    drop(probe);
    match probe_rx.recv_timeout(TRAY_PROBE_TIMEOUT) {
        Ok(result) => result,
        Err(_) => Some("среда трея не ответила вовремя"),
    }
}

#[cfg(not(target_os = "linux"))]
fn tray_environment() -> Option<&'static str> {
    None
}

fn main() {
    std::process::exit(run());
}

/// Коды выхода: 0 — штатная остановка (сигнал, закрытие окна или конец
/// потока), 2 — ошибка аргументов, запуска тракта (нет аудиоустройства,
/// поток не MP3) или сбой живого цикла.
/// Возврат консоли headless-режиму на Windows: атрибут
/// `windows_subsystem = "windows"` делает бинарь GUI — терминал при
/// запуске не открывается, но stderr без консоли невидим. Аттач к
/// родительскому терминалу и CONOUT$ в стандартные хендлы возвращают
/// статусы при запуске из терминала; при старте двойным кликом родителя
/// нет — AttachConsole отказывает, это штатный GUI-режим.
#[cfg(target_os = "windows")]
fn attach_console_for_headless() {
    use windows_sys::Win32::Foundation::{GENERIC_WRITE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{CreateFileW, FILE_SHARE_WRITE, OPEN_EXISTING};
    use windows_sys::Win32::System::Console::{
        ATTACH_PARENT_PROCESS, AttachConsole, STD_ERROR_HANDLE, STD_OUTPUT_HANDLE, SetStdHandle,
    };

    // "CONOUT$\0" в UTF-16 вручную: w!-макроса у windows-sys нет.
    let conout_name: [u16; 8] = [67, 79, 78, 79, 85, 84, 36, 0];
    unsafe {
        if AttachConsole(ATTACH_PARENT_PROCESS) == 0 {
            return;
        }
        let conout = CreateFileW(
            conout_name.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_WRITE,
            std::ptr::null(),
            OPEN_EXISTING,
            0,
            std::ptr::null_mut(),
        );
        if conout == INVALID_HANDLE_VALUE {
            return;
        }
        SetStdHandle(STD_OUTPUT_HANDLE, conout);
        SetStdHandle(STD_ERROR_HANDLE, conout);
    }
}

/// Печать результата утилитного запуска в stdout без паники на закрытом
/// пайпе — та же дисциплина, что у [`sevfm::say`] для stderr
/// (`sevfm --clear-cache | head` не должен заканчиваться кодом 101):
/// код выхода важнее записи.
fn print_line(message: &str) {
    use std::io::Write;
    let _ = writeln!(std::io::stdout().lock(), "{message}");
}

/// Русская форма множественного для «файл» (вывод `--clear-cache`):
/// 1 файл, 2 файла, 5 файлов, 11 файлов, 21 файл.
fn plural_files(count: u32) -> &'static str {
    match (count / 10 % 10, count % 10) {
        (1, _) => "файлов",
        (_, 1) => "файл",
        (_, 2..=4) => "файла",
        _ => "файлов",
    }
}

/// Освобождённый объём в человекочитаемом виде для вывода
/// `--clear-cache` (design D5): Б → КиБ → МиБ → ГиБ по величине.
/// Ветка ГиБ — для кешей, росших без лимита до этого change'а
/// (находка oracle-ревью).
fn format_bytes(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = KIB * KIB;
    const GIB: u64 = MIB * KIB;
    match bytes {
        0..KIB => format!("{bytes} Б"),
        KIB..MIB => format!("{:.1} КиБ", bytes as f64 / KIB as f64),
        MIB..GIB => format!("{:.1} МиБ", bytes as f64 / MIB as f64),
        _ => format!("{:.1} ГиБ", bytes as f64 / GIB as f64),
    }
}

fn run() -> i32 {
    let launch = match parse_args(std::env::args_os().skip(1)) {
        Ok(launch) => launch,
        Err(message) => {
            say(&message);
            return EXIT_FAILURE;
        }
    };

    // Windows: у GUI-бинаря нет консоли — headless и утилитный запуск
    // `--clear-cache` аттачат родительскую, чтобы их вывод был виден при
    // запуске из терминала. Вызов до первого say()/печати: стандартные
    // хендлы читаются лениво, при записи.
    #[cfg(target_os = "windows")]
    if launch.headless || launch.clear_cache {
        attach_console_for_headless();
    }

    // Утилитный запуск `--clear-cache` (design D5 cover-cache-cleanup):
    // очистить кеш обложек и выйти до всего остального — ни окна, ни
    // воспроизведения, ни воркеров. Частичная неудача — предупреждение
    // и код 2: тихий успех при несостоявшейся очистке вводит в
    // заблуждение (находка ревью).
    if launch.clear_cache {
        // Оба кеша — обложек и текстов (спека album-art «Ручная очистка
        // кеша обложек» в редакции add-lyrics-panel): вывод суммарный.
        let (cover_files, cover_bytes, cover_failed) = clear_cover_cache();
        let (lyrics_files, lyrics_bytes, lyrics_failed) = clear_lyrics_cache();
        let (files, bytes, failed) = (
            cover_files + lyrics_files,
            cover_bytes + lyrics_bytes,
            cover_failed + lyrics_failed,
        );
        if failed > 0 {
            say(&format!(
                "кеш очищен частично: не удалось удалить {failed} {} (см. журнал)",
                plural_files(failed)
            ));
            return EXIT_FAILURE;
        }
        print_line(&format!(
            "Кеш очищен (обложки и тексты): {files} {}, освобождено {}",
            plural_files(files),
            format_bytes(bytes)
        ));
        return EXIT_SUCCESS;
    }

    // Флаг завершения процесса — головной стоп для любой сессии:
    // в headless его ставит сигнал (плюс сторож выхода), в UI — сигнал
    // дублирует им прямой stop активной сессии.
    let process_stop = Arc::new(AtomicBool::new(false));

    // Связка окна — только в UI-режиме: её конструктор поднимает сервис
    // обложек, headless создаёт свой в run_headless (находка ревью:
    // второй воркер обложек в headless был бы осиротевшим).
    let ui_mode = !launch.headless;
    let binding: Option<SharedUiBinding> = ui_mode.then(|| {
        Arc::new(Mutex::new(UiBinding::new(
            launch.url.clone(),
            process_stop.clone(),
        )))
    });

    // Обработчик сигнала — один на процесс (ограничение крейта), ставится
    // до ветвления режимов (design D5). Действие выбирается по режиму:
    // headless — только флаг (дальше сторож), UI — стоп активной сессии
    // и выход из цикла событий.
    if ctrlc::set_handler({
        let process_stop = process_stop.clone();
        let binding = binding.clone();
        move || {
            process_stop.store(true, Ordering::SeqCst);
            if let Some(binding) = binding.as_ref() {
                // Паника в обработчике сигнала недопустима: отравленный
                // замок не должен мешать главному действию — выходу из
                // цикла событий.
                if let Ok(ui) = binding.lock()
                    && let Some(session) = ui.session.as_ref()
                {
                    session.stop();
                }
                // Разрешён из любого потока; ошибка «цикл не запущен или
                // уже завершён» не важна — окно закрывается и само.
                let _ = slint::quit_event_loop();
            }
        }
    })
    .is_err()
    {
        say("не удалось установить обработчик сигнала");
        return EXIT_FAILURE;
    }

    if launch.headless {
        run_headless(&launch.url, &process_stop)
    } else {
        run_ui(
            &binding.expect("связка окна создана только в UI-режиме"),
            &process_stop,
            launch.minimized,
        )
    }
}

/// CLI-режим (`--headless`): тракт сразу, статусы и эфир в stderr.
///
/// Коды выхода: 0 — штатная остановка (сигнал или конец потока),
/// 2 — ошибка запуска тракта или сбой живого цикла.
fn run_headless(url: &str, process_stop: &Arc<AtomicBool>) -> i32 {
    // Сторож выхода: сигнал может прийти, когда главный поток заблокирован
    // (ожидание данных, декодирование) — выход делаем сразу, без
    // drop/join аудио-потоков (design D5: ресурсы освобождает процесс).
    {
        let stop = process_stop.clone();
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(POLL_INTERVAL);
            }
            say("остановка по сигналу…");
            std::process::exit(0);
        });
    }

    say(&format!("подключение к {}…", redact_url(url)));
    let mut session = match PlayerSession::start(url.to_owned(), process_stop.clone()) {
        Ok(session) => session,
        Err(e) => {
            say(&format!("не удалось запустить поток чтения: {e}"));
            return EXIT_FAILURE;
        }
    };

    // Статус — по переходам: «Подключение» предсеяно (строка подключения
    // уже напечатана); станция и первый трек видны уже в фазе предбуфера —
    // метаданные приходят с первыми байтами.
    let mut ether_printer = NowPlayingPrinter::new();
    let mut last_status = Some(PlaybackStatus::Connecting);
    // Обложки в headless (спека album-art): тот же сервис, исходы поиска
    // пишет в лог сам воркер — здесь только подписка на смену трека
    // (дедупликация по значению, как у эфирной печати).
    let covers = Covers::start();
    let mut cover_target: Option<TrackInfo> = None;
    while session.is_running() {
        let tick = session.tick();
        ether_printer.poll(&tick.station, &tick.track);
        if tick.track != cover_target {
            cover_target = tick.track.clone();
            covers.track_changed(match &tick.track {
                Some(TrackInfo::Track { artist, title }) => Some((artist, title)),
                _ => None,
            });
        }
        // Ответы только вычитываем: находки и промахи уже в логе воркера.
        while covers.poll_reply().is_some() {}
        // Живой цикл: пауза — точный флаг underrun декодера, а не «буфер
        // пуст» (звук идёт и на низком уровне заполнения).
        let status = playback_status(tick.net, tick.playback_started, tick.underrun);
        if last_status != Some(status) {
            say(&format!("состояние: {}", status.label()));
            last_status = Some(status);
        }
        std::thread::sleep(POLL_INTERVAL);
    }

    // Классификация исхода — в сессии (порядок и сообщения прежнего
    // `run()`): Fatal → диагностика и код 2, Stopped → 0.
    match session.join() {
        SessionOutcome::Stopped => 0,
        SessionOutcome::Fatal(message) => {
            say(&message);
            EXIT_FAILURE
        }
    }
}

/// Режим окна по умолчанию: окно в «Остановлено», тракт — по «Играть».
/// `minimized` (change add-minimized-tray-launch): после показа окно
/// скрывается в трей и сессия стартует автоматически — при живом трее.
fn run_ui(binding: &SharedUiBinding, process_stop: &Arc<AtomicBool>, minimized: bool) -> i32 {
    // Жив ли трей (design D5): закрывает ли окно «в трей» или завершает
    // процесс. Взводится созданием tray-компонента; без трея закрытие
    // окна — полный выход, как прежде.
    let tray_alive = Arc::new(AtomicBool::new(false));
    let window = match PlayerWindow::new() {
        Ok(window) => window,
        Err(e) => {
            say(&format!("не удалось открыть окно: {e}"));
            return EXIT_FAILURE;
        }
    };
    // Идентификатор окна (app_id на Wayland, WM_CLASS на X11): панель задач
    // резолвит его в sevfm.desktop и показывает герб. Без app_id Wayland
    // связать окно с приложением не может — на таскбаре заглушка.
    // Читается адаптером при создании winit-окна (в event loop), поэтому
    // успевает и после new(), главное — до run_event_loop.
    slint::set_xdg_app_id("sevfm").expect("app_id задаётся при живой платформе");
    window.set_status(UiState::Stopped.label().into());
    window.set_status_kind(window_status_kind(UiState::Stopped.kind()));
    window.set_can_play(true);
    window.set_can_stop(false);
    // Заглушка обложки — отдельное свойство окна (design D2 add-tray):
    // Rust читает его и для poll-таймера, и для хендлеров команд.
    // Старт в «Остановлено» — уже с заглушкой (спека player-ui): у
    // свойства `cover` дефолта больше нет.
    let placeholder_cover = window.get_placeholder_cover();
    // Источник гасим вместе с первой заглушкой (design D6
    // add-cover-source-watermark): дефолт свойства пуст, но связку
    // держим рядом с `set_cover`, чтобы обе точки не разъехались.
    window.set_cover(placeholder_cover.clone());
    window.set_cover_source("".into());
    // Текст песни (change add-lyrics-panel): панель закрыта, кнопка и
    // содержимое пусты до первого трека; ширину кадра задаст само
    // свойство panel-open в разметке.
    window.set_panel_open(false);
    window.set_can_lyrics(false);
    window.set_lyrics("".into());
    window.set_lyrics_source("".into());
    // Версия сборки в заголовке (просьба пользователя при приёмке):
    // версия пакета, debug-сборка помечена -dev — приёмка не путается
    // с релизным бинарником.
    window.set_app_version(
        if cfg!(debug_assertions) {
            concat!(env!("CARGO_PKG_VERSION"), "-dev")
        } else {
            env!("CARGO_PKG_VERSION")
        }
        .into(),
    );

    // Трей (design D1/D3 add-tray): единая иконка приложения, меню —
    // декларативно в .slint, бэкенд строит Slint. Отказ — только лог:
    // окно работает, close-to-tray выключен, закрытие окна возвращает
    // полный выход. Встроенный трей создаётся асинхронно и его отказ
    // не виден из `new()` (ksni-спавн в цикле событий) — среду (шина +
    // SNI-хост) пробуем сами, иначе close-to-tray включился бы при
    // мёртвом/невидимом трее (спека system-tray «Деградация»).
    let tray = match tray_environment() {
        None => PlayerTray::new()
            .inspect_err(|e| say(&format!("трей недоступен: {e}")))
            .ok(),
        Some(reason) => {
            say(&format!("трей недоступен: {reason}"));
            None
        }
    };
    if tray.is_some() {
        tray_alive.store(true, Ordering::SeqCst);
    }
    if let Some(tray) = tray.as_ref() {
        // Команды меню — общие хендлеры (design D2); «Выход» — тот же
        // путь, что сигнал.
        {
            let binding = binding.clone();
            let weak = window.as_weak();
            tray.on_play(move || {
                if let Some(window) = weak.upgrade() {
                    command_play(&binding, &window);
                }
            });
        }
        {
            let binding = binding.clone();
            tray.on_stop(move || command_stop(&binding));
        }
        {
            let weak = window.as_weak();
            tray.on_toggle_window(move || {
                if let Some(window) = weak.upgrade() {
                    command_toggle_window(&window);
                }
            });
        }
        tray.on_quit(command_quit);
    }

    // MPRIS (design D4 add-tray): сервис в отдельном потоке, команды —
    // в общий event loop; отказ шины — только лог, трей не нужен.
    #[cfg(target_os = "linux")]
    let mpris = {
        use mpris_service::{Mpris, MprisCommand};
        let binding = binding.clone();
        let weak = window.as_weak();
        Mpris::start(Arc::new(move |command| {
            let command = match command {
                MprisCommand::Play => UiCommand::Play,
                MprisCommand::Stop => UiCommand::Stop,
                MprisCommand::PlayPause => UiCommand::PlayPause,
                MprisCommand::Raise => UiCommand::Raise,
                MprisCommand::Quit => UiCommand::Quit,
                MprisCommand::NextStation => UiCommand::NextStation,
                MprisCommand::PreviousStation => UiCommand::PreviousStation,
            };
            spawn_ui_command(command, &binding, weak.clone());
        }))
    };

    // «Играть» и «Стоп» — общие хендлеры команд (design D2 add-tray):
    // тот же код зовут меню трея и MPRIS; кнопки лишь доставляют
    // команду в главный поток, где живёт цикл событий.
    {
        let binding = binding.clone();
        let weak = window.as_weak();
        window.on_play(move || {
            let Some(window) = weak.upgrade() else { return };
            command_play(&binding, &window);
        });
    }
    {
        let binding = binding.clone();
        window.on_stop(move || command_stop(&binding));
    }
    // Кнопка «Т» (change add-lyrics-panel): та же доставка команды в
    // главный поток, что у «Играть»/«Стоп».
    {
        let binding = binding.clone();
        let weak = window.as_weak();
        window.on_toggle_panel(move || {
            let Some(window) = weak.upgrade() else { return };
            command_toggle_panel(&binding, &window);
        });
    }
    // Переключатель эфиров (change add-station-switcher): сегмент живёт
    // в окне — callback и так на потоке цикла событий, доставка не нужна.
    {
        let binding = binding.clone();
        let weak = window.as_weak();
        window.on_switch_station(move |requested| {
            let Some(window) = weak.upgrade() else { return };
            command_switch_station(&binding, &window, requested);
        });
    }
    // Герб-заглушка для mpris:artUrl (change add-mpris-placeholder-art):
    // извлекается один раз при старте — тот же ассет, что рисует окно;
    // недоступный каталог — деградация (artUrl опускается, как раньше).
    // Только Linux: единственный потребитель — poll-такт MPRIS.
    #[cfg(target_os = "linux")]
    let placeholder_art =
        sevfm::cover::ensure_placeholder_cover().map(|path| sevfm::mpris::file_uri(&path));
    // Имена эфиров — из константы (один источник правды с Rust), активный
    // индекс — по URL запуска: пользовательский URL даёт сегмент без
    // выделения (спека player-ui «Переключатель эфиров»).
    window.set_station_names(
        std::rc::Rc::new(slint::VecModel::from(
            STATIONS
                .iter()
                .map(|station| slint::SharedString::from(station.name))
                .collect::<Vec<_>>(),
        ))
        .into(),
    );
    window.set_station_index(station_index_for(
        binding
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .url
            .as_str(),
    ));

    // Poll-таймер (design D3): создаётся в главном потоке (ограничение
    // Slint — поток, не факт запуска цикла) и живёт до конца run_ui —
    // drop таймера глушит его. Читает слоты сессии, прогоняет модель
    // окна с дедупликацией и пишет только изменения.
    let timer = slint::Timer::default();
    {
        let binding = binding.clone();
        let weak = window.as_weak();
        let process_stop = process_stop.clone();
        // Хендл трея для poll-такта: Timer живёт на потоке Slint, VRc
        // переносить между потоками не нужно.
        let tray = tray.as_ref().map(|tray| tray.clone_strong());
        timer.start(slint::TimerMode::Repeated, POLL_INTERVAL, move || {
            // Сигнал до старта цикла терял quit_event_loop (Slint не
            // латчит запрос без цикла — NoEventLoopProvider): повторяем
            // выход по флагу из первого же тика.
            if process_stop.load(Ordering::SeqCst) {
                let _ = slint::quit_event_loop();
            }
            let Some(window) = weak.upgrade() else { return };
            // Отравленный замок не глушит poll-такт: паника под замком
            // уже напечатана хуком, а глушение здесь заморозило бы
            // окно, трей и MPRIS молча и навечно при живых командах
            // (находка ревью hunter).
            let mut ui = binding
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let tick = ui.session.as_ref().map(|session| session.tick());
            // Снапшот внешних поверхностей — один на такт (design D2):
            // трей обновляет свойства, MPRIS шлёт статус и метаданные;
            // дедупликацию делают сами потребители (ChangeTracker у
            // свойств, Player у PlaybackStatus/Metadata).
            let snapshot = TraySnapshot::from_tick(tick.as_ref(), window.window().is_visible());
            if let Some(tray) = tray.as_ref() {
                tray.set_tray_tooltip(snapshot.tooltip().into());
                tray.set_can_play(snapshot.can_play());
                tray.set_can_stop(snapshot.can_stop());
                tray.set_window_visible(snapshot.window_visible);
            }
            #[cfg(target_os = "linux")]
            if let Some(mpris) = mpris.as_ref() {
                // artUrl зеркалит обложку окна (change
                // add-mpris-placeholder-art): у музыкального трека —
                // кеш-обложка, во всех состояниях заглушки (вставка,
                // сырой StreamTitle, остановка, трек без обложки) —
                // герб. Имя файла кеша — sha256, базовый каталог из
                // XDG/HOME требует экранирования (находка аудита —
                // sevfm::mpris::file_uri).
                let art_url = match &snapshot.track {
                    TrackSlot::Track { artist, title } => {
                        sevfm::cover::cached_cover_path(artist, title)
                            .map(|path| sevfm::mpris::file_uri(&path))
                            .or_else(|| placeholder_art.clone())
                    }
                    _ => placeholder_art.clone(),
                };
                mpris.push(mpris_service::MprisUpdate {
                    playback: sevfm::mpris::MprisPlayback::of(&snapshot),
                    track: sevfm::mpris::MprisTrack::of(&snapshot),
                    art_url,
                    stream_url: ui.url.clone(),
                });
            }
            let Some(tick) = tick else { return };
            let update = ui.view.poll(&tick);
            if let Some(station) = update.station {
                window.set_station(station.unwrap_or_default().into());
            }
            if let Some(slot) = update.track {
                // Обложка следует правилу видимости трек-строки (спека
                // player-ui/album-art): трек — асинхронный поиск, сырое
                // название, вставка и остановка — заглушка без сети.
                match &slot {
                    TrackSlot::Track { artist, title } => {
                        // Мёртвый воркер обложек (спека album-art
                        // «Диагностика аварии воркера»): новые треки —
                        // заглушка сразу; ответа не будет, а обложка
                        // предыдущего трека не должна задерживаться на
                        // окне (находка ревью P1).
                        if ui.covers.is_dead() {
                            // Источник — вместе с заглушкой (design D6
                            // add-cover-source-watermark).
                            window.set_cover(placeholder_cover.clone());
                            window.set_cover_source("".into());
                        } else {
                            ui.covers.track_changed(Some((artist, title)));
                        }
                    }
                    _ => {
                        ui.covers.track_changed(None);
                        // Источник — вместе с заглушкой (design D6
                        // add-cover-source-watermark).
                        window.set_cover(placeholder_cover.clone());
                        window.set_cover_source("".into());
                    }
                }
                // Текст песни — по правилу видимости трек-строки (change
                // add-lyrics-panel): музыкальный трек — поиск, если воркер
                // жив (мёртвый гасит кнопку сразу — спека lyrics «Отказы
                // текста не влияют на воспроизведение»); не-музыка —
                // гашение без сети (спека lyrics «Не-музыка не ищется»).
                let lyrics_target = match lyrics_slot_for_track(&slot) {
                    LyricsSlot::Searching if !ui.lyrics.is_dead() => {
                        let TrackSlot::Track { artist, title } = &slot else {
                            // Инвариант lyrics_slot_for_track: Searching
                            // возможен только у Track-слота.
                            unreachable!("Searching даёт только TrackSlot::Track");
                        };
                        ui.lyrics
                            .track_changed(Some((artist.as_str(), title.as_str())));
                        LyricsSlot::Searching
                    }
                    LyricsSlot::Searching => LyricsSlot::Missing,
                    LyricsSlot::Missing => {
                        ui.lyrics.track_changed(None);
                        LyricsSlot::Missing
                    }
                    // Слот текста — исход воркера, lyrics_slot_for_track
                    // его не возвращает.
                    LyricsSlot::Found { .. } => unreachable!("lyrics_slot_for_track без Found"),
                };
                // Заимствования разведены: emit от ui.view живёт отдельно,
                // запись в окно берёт &mut ui (панель закрывается на
                // Missing — спека player-ui «Смена трека при открытой
                // панели» в редакции приёмки 5.3).
                let emitted = ui.view.update_lyrics(lyrics_target);
                if let Some(slot) = emitted {
                    set_lyrics_view(&mut ui, &window, &slot);
                }
                // Трек-строка (правило чек-листа 4.3): трек — исполнитель
                // и название; сырой StreamTitle — только название;
                // заглушка — название станции (без станции строка пуста
                // и скрыта разметкой).
                let (artist, title) = match slot {
                    TrackSlot::Track { artist, title } => (artist, title),
                    TrackSlot::Title { title } => (String::new(), title),
                    TrackSlot::Placeholder { station } => {
                        (String::new(), station.unwrap_or_default())
                    }
                };
                // Артист капсом (design D5): у Slint нет text-transform,
                // преобразование делает связка при записи в окно.
                window.set_artist(artist.to_uppercase().into());
                window.set_track_title(title.into());
            }
            // Ответы воркера обложек: устаревшие гасятся генерацией
            // внутри сервиса, поэтому каждый доставленный применим;
            // промах — заглушка (спека album-art).
            while let Some(reply) = ui.covers.poll_reply() {
                // Источник ставится строго вместе с обложкой (design D6
                // add-cover-source-watermark): иначе при смене трека
                // плашка «мигнула» бы именем прошлого источника поверх
                // новой обложки (спека player-ui «Смена трека»).
                match reply {
                    CoverReply::Found(image) => {
                        // Инвариант пары (design D6
                        // add-cover-source-watermark, спека player-ui
                        // «Смена трека»): обложка и источник ставятся в
                        // одном кадре таймера, без выхода в цикл событий
                        // между записями; при рефакторинге пару не
                        // разрывать — старая плашка поверх новой
                        // обложки и есть «мигнувшее» имя прошлого
                        // источника. Источник — первым: если между
                        // записями встанет промежуточный кадр,
                        // безопаснее свежая плашка над старой обложкой,
                        // чем устаревшее имя поверх новой.
                        // None — обложка без источника (старый кеш,
                        // повреждённый sidecar): пустая строка гасит
                        // плашку, не ошибка.
                        window.set_cover_source(
                            image
                                .source
                                .map(|service| service.name())
                                .unwrap_or_default()
                                .into(),
                        );
                        window.set_cover(slint_cover(&image));
                    }
                    CoverReply::Miss => {
                        window.set_cover(placeholder_cover.clone());
                        window.set_cover_source("".into());
                    }
                }
            }
            // Смерть воркера после эмитинга Searching (находка
            // hunter-ревью): ответ не придёт никогда — гасим слот в этот
            // же тик, не дожидаясь смены трека; иначе открытая пустая
            // панель 880px с неактивной кнопкой «Т» несводима (дед-энд,
            // который D12 закрывал). Найденный текст не трогаем — он уже
            // доставлен и показан, авария не отменяет показ.
            if ui.view.lyrics_searching()
                && ui.lyrics.is_dead()
                && let Some(slot) = ui.view.update_lyrics(LyricsSlot::Missing)
            {
                set_lyrics_view(&mut ui, &window, &slot);
            }
            // Ответы воркера текстов (change add-lyrics-panel):
            // устаревшие гасятся генерацией внутри сервиса, каждый
            // доставленный применим.
            while let Some(reply) = ui.lyrics.poll_reply() {
                let slot = match reply {
                    LyricsReply::Found { text, source } => LyricsSlot::Found {
                        text,
                        source: source.map(|service| service.name().to_owned()),
                    },
                    LyricsReply::Missing => LyricsSlot::Missing,
                };
                let emitted = ui.view.update_lyrics(slot);
                if let Some(slot) = emitted {
                    set_lyrics_view(&mut ui, &window, &slot);
                }
            }
            if let Some(status) = update.status {
                window.set_status(status.label().into());
                window.set_status_kind(window_status_kind(status.kind()));
                window.set_can_play(status == UiState::Stopped);
                window.set_can_stop(status != UiState::Stopped);
                // Остановка (в том числе фатальная) закрывает панель
                // текста (спека player-ui «Остановка закрывает панель»);
                // окно сжимается по изменению panel-open в разметке.
                if status == UiState::Stopped && ui.panel_open {
                    ui.panel_open = false;
                    window.set_panel_open(false);
                }
                // Исход сессии — в stderr: ошибки в окне мимолётны, а
                // таймлайн Играть/Стоп/ошибка нужен и в логе.
                if status == UiState::Stopped
                    && let Some(outcome) = &tick.outcome
                {
                    match outcome {
                        SessionOutcome::Stopped => say("сессия завершена: остановлено"),
                        SessionOutcome::Fatal(message) => {
                            say(&format!("сессия завершена: ошибка — {message}"));
                        }
                    }
                }
            }
            if let Some(error) = update.error {
                window.set_error(error.into());
            }
            // Смена эфира из потока — в stderr: вставка в окне видна
            // заглушкой, но в логе смена метаданных обязана быть видна.
            if let Some(ether) = update.ether {
                match ether {
                    TrackInfo::Track { artist, title } => {
                        say(&format!("эфир: {artist} — {title}"));
                    }
                    TrackInfo::Insert { title } => {
                        say(&format!("эфир: вставка ({title}) — в окне заглушка"));
                    }
                    TrackInfo::Raw { title } => {
                        say(&format!("эфир: {title}"));
                    }
                }
            }
            // Отложенный автозапуск переключённого эфира (change
            // add-station-switcher): воркер прошлой сессии завершился,
            // гейт can-play открылся в этом же такте — играем выбранный
            // эфир общим command_play (гейт внутри не пустит раньше).
            if ui.pending_play && window.get_can_play() {
                ui.pending_play = false;
                drop(ui);
                command_play(&binding, &window);
            }
        });
    }

    // Свёрнутый старт (change add-minimized-tray-launch, design D2/D3):
    // окно скрывается в трей и сессия стартует автоматически тем же
    // command_play, что и кнопка «Играть». Hide — до window.show() ниже
    // (показ явный, until_quit не показывает окно за нас): окно вообще
    // не появляется на экран, вместо «мигания». Автозапуск — в цикл
    // событий (Slint: окно трогает только поток цикла). Без живого трея
    // hide пропускается (спека system-tray «Деградация»: окно не уходит
    // «в никуда»), автозапуск выполняется в любом случае.
    let hide_on_start = minimized && tray.is_some();
    if minimized {
        say("свёрнутый старт: автозапуск");
        // Связка клонируется в замыкание: invoke_from_event_loop
        // требует 'static (паттерн spawn_ui_command).
        let binding = binding.clone();
        let weak = window.as_weak();
        if let Err(e) = slint::invoke_from_event_loop(move || {
            let Some(window) = weak.upgrade() else { return };
            command_play(&binding, &window);
        }) {
            say(&format!("свёрнутый старт: автозапуск не доставлен: {e}"));
        }
    }

    // Close-to-tray (design D5): закрытие окна при живом трее лишь
    // скрывает окно — процесс и воспроизведение живут, полный выход
    // идёт через quit_event_loop («Выход» из трея, сигнал, MPRIS Quit)
    // и разбирается одинаковым teardown ниже. Хендлер обязателен и без
    // трея: под until_quit закрытие по умолчанию не завершает цикл.
    {
        let tray_alive = tray_alive.clone();
        window.window().on_close_requested(move || {
            say(&format!(
                "закрытие окна: трей жив = {}",
                tray_alive.load(Ordering::SeqCst)
            ));
            if !tray_alive.load(Ordering::SeqCst) {
                let _ = slint::quit_event_loop();
            }
            slint::CloseRequestResponse::HideWindow
        });
    }

    // Цикл — до явного quit_event_loop (design D5): скрытие последнего
    // окна (в том числе в close-to-tray) цикл не завершает — семантика
    // run_event_loop_until_quit (slint: set_event_loop_quit_on_last_
    // window_closed(false)). Показ окна явный: until_quit не делает
    // этого за нас, в отличие от window.run(). Свёрнутый старт окно не
    // показывает вовсе (спека system-tray «Запуск свёрнутым в трей»).
    if !hide_on_start && let Err(e) = window.show() {
        say(&format!("не удалось показать окно: {e}"));
        return EXIT_FAILURE;
    }
    let event_loop = slint::run_event_loop_until_quit();
    drop(timer);

    // Разбор после цикла событий (закрытие окна или сигнал): остановка
    // сессии и join воркера со сторожем-страховкой — гарантия «код 0
    // ≤ 1 с» (design D5), как сторож headless. Отравленный замок не
    // отменяет разбор: данных связки достаточно и из отравленного
    // состояния (паника в коллбеке уже напечатана хуком), а выходить
    // здесь надо всегда — иначе сессия переживёт закрытие окна.
    let mut ui = binding
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(session) = ui.session.as_mut() {
        session.stop();
        let joined = Arc::new(AtomicBool::new(false));
        let watchdog = {
            let joined = joined.clone();
            std::thread::spawn(move || {
                std::thread::sleep(JOIN_DEADLINE);
                // Join завис — выходим напрямую, ресурсы освободит
                // процесс; код 0 даже в этой аномалии (спека).
                if !joined.load(Ordering::SeqCst) {
                    std::process::exit(0);
                }
            })
        };
        session.join();
        joined.store(true, Ordering::SeqCst);
        drop(watchdog); // поток отвязан: главный выход завершит его
    }

    match event_loop {
        Ok(()) => 0,
        Err(e) => {
            say(&format!("цикл событий завершён с ошибкой: {e}"));
            EXIT_FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Вывод `--clear-cache` (design D5): форма множественного «файл»
    /// (1/2/5, 11, 21) и границы форматирования объёма Б → КиБ → МиБ.
    #[test]
    fn plural_and_byte_format_edges() {
        assert_eq!(plural_files(0), "файлов");
        assert_eq!(plural_files(1), "файл");
        assert_eq!(plural_files(2), "файла");
        assert_eq!(plural_files(5), "файлов");
        assert_eq!(plural_files(11), "файлов");
        assert_eq!(plural_files(21), "файл");
        assert_eq!(plural_files(111), "файлов");

        assert_eq!(format_bytes(0), "0 Б");
        assert_eq!(format_bytes(1023), "1023 Б");
        assert_eq!(format_bytes(1024), "1.0 КиБ");
        assert_eq!(format_bytes(1536), "1.5 КиБ");
        assert_eq!(format_bytes(1024 * 1024), "1.0 МиБ");
        assert_eq!(format_bytes(3 * 1024 * 1024 + 512 * 1024), "3.5 МиБ");
        assert_eq!(format_bytes(1024 * 1024 * 1024), "1.0 ГиБ");
        assert_eq!(
            format_bytes(2 * 1024 * 1024 * 1024 + 512 * 1024 * 1024),
            "2.5 ГиБ"
        );
    }
}
