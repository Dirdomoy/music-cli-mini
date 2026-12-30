mod smtc;

use super::{Events, Shared};
use std::io;
use std::ptr::null;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use windows::core::w;
use windows_sys::Win32::Foundation::{HWND, LPARAM, LRESULT, WAIT_FAILED, WPARAM};
use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
use windows_sys::Win32::UI::WindowsAndMessaging::*;

pub(super) fn start(shared: Arc<Shared>, events: Events) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("music-win32-smtc".into())
        .spawn(move || {
            if let Err(error) = run(&shared, &events) {
                events.diagnostic(format!("Фоновое управление Windows: {error}"));
            }
        })
}

fn run(shared: &Shared, events: &Events) -> io::Result<()> {
    let window = Window::create()?;
    let apartment = smtc::Apartment::initialize();
    let mut smtc = match apartment
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|_| smtc::Smtc::new(window.0, events))
    {
        Ok(smtc) => Some(smtc),
        Err(error) => {
            events.diagnostic(format!("SMTC недоступен: {error}"));
            None
        }
    };
    let mut message = MSG::default();
    while !shared.stopping() {
        let state = shared.snapshot();
        if let Some(session) = &mut smtc
            && let Err(error) = session.sync(state)
        {
            events.diagnostic(format!("SMTC отключён после ошибки обновления: {error}"));
            smtc = None;
        }
        if unsafe { MsgWaitForMultipleObjectsEx(0, null(), 50, QS_ALLINPUT, MWMO_INPUTAVAILABLE) }
            == WAIT_FAILED
        {
            return Err(io::Error::last_os_error());
        }
        for _ in 0..64 {
            if shared.stopping()
                || unsafe { PeekMessageW(&mut message, std::ptr::null_mut(), 0, 0, PM_REMOVE) } == 0
            {
                break;
            }
            if message.message == WM_QUIT {
                return Ok(());
            }
            unsafe {
                TranslateMessage(&message);
                DispatchMessageW(&message);
            }
        }
    }
    Ok(())
}

struct Window(HWND);

impl Window {
    fn create() -> io::Result<Self> {
        let class = w!("music-cli.smtc");
        unsafe {
            let instance = GetModuleHandleW(null());
            if instance.is_null() {
                return Err(io::Error::last_os_error());
            }
            let descriptor = WNDCLASSW {
                lpfnWndProc: Some(window_proc),
                hInstance: instance,
                lpszClassName: class.as_ptr(),
                ..Default::default()
            };
            if RegisterClassW(&descriptor) == 0 {
                return Err(io::Error::last_os_error());
            }
            let hwnd = CreateWindowExW(
                WS_EX_TOOLWINDOW,
                class.as_ptr(),
                w!("music-cli").as_ptr(),
                WS_POPUP,
                0,
                0,
                0,
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                instance,
                null(),
            );
            if hwnd.is_null() {
                let error = io::Error::last_os_error();
                UnregisterClassW(class.as_ptr(), instance);
                return Err(error);
            }
            Ok(Self(hwnd))
        }
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        unsafe {
            DestroyWindow(self.0);
            UnregisterClassW(w!("music-cli.smtc").as_ptr(), GetModuleHandleW(null()));
        }
    }
}

unsafe extern "system" fn window_proc(
    hwnd: HWND,
    message: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    unsafe { DefWindowProcW(hwnd, message, wparam, lparam) }
}
