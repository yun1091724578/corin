//! Windows FFI boundary. Attribute values and inherited pipe handles stay alive
//! through CreateProcessW. Only the managed owner can resume the initial thread.
use corin_process::os_job::SuspendedChild;
use std::{
    ffi::{c_void, OsStr},
    io,
    mem::{size_of, zeroed},
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    process::Command,
    ptr::{null, null_mut},
};
use windows_sys::Win32::{
    Foundation::{LocalFree, SetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT},
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            SDDL_REVISION_1,
        },
        Cryptography::{BCryptGenRandom, BCRYPT_USE_SYSTEM_PREFERRED_RNG},
        EqualSid, FreeSid, GetTokenInformation, Isolation,
        Isolation::{
            CreateAppContainerProfile, DeleteAppContainerProfile,
            DeriveAppContainerSidFromAppContainerName,
        },
        TokenAppContainerSid, TokenUser, PSID, SECURITY_ATTRIBUTES, SECURITY_CAPABILITIES,
        TOKEN_APPCONTAINER_INFORMATION, TOKEN_INFORMATION_CLASS, TOKEN_QUERY, TOKEN_USER,
    },
    Storage::FileSystem::{
        CreateDirectoryW, GetDriveTypeW, GetVolumeInformationW, GetVolumePathNameW,
    },
    System::{
        Pipes::CreatePipe,
        Threading::{
            CreateProcessW, DeleteProcThreadAttributeList, GetCurrentProcess,
            InitializeProcThreadAttributeList, OpenProcessToken, UpdateProcThreadAttribute,
            CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT,
            EXTENDED_STARTUPINFO_PRESENT, LPPROC_THREAD_ATTRIBUTE_LIST,
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES,
            STARTF_USESTDHANDLES, STARTUPINFOEXW,
        },
    },
};

fn ok(v: i32) -> io::Result<()> {
    if v == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn wide(s: impl AsRef<OsStr>) -> io::Result<Vec<u16>> {
    let mut out = s.as_ref().encode_wide().collect::<Vec<_>>();
    if out.contains(&0) {
        return Err(super::unsupported("embedded NUL"));
    }
    out.push(0);
    Ok(out)
}

struct Local(*mut c_void);
impl Drop for Local {
    fn drop(&mut self) {
        unsafe {
            LocalFree(self.0);
        }
    }
}
struct Sid(PSID);
impl Drop for Sid {
    fn drop(&mut self) {
        unsafe {
            FreeSid(self.0);
        }
    }
}
#[derive(Debug)]
pub(super) struct Profile {
    name: Vec<u16>,
    /// Never release the exclusive handle until cleanup has completed.
    _lease: std::fs::File,
}

pub(super) fn lock(root: &Path) -> io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT)
        .share_mode(0)
        .open(root.join("profile.lease"))
        .map_err(|e| io::Error::new(e.kind(), format!("sandbox busy or lease unavailable: {e}")))?;
    if !file.metadata()?.is_file() || !single_link(&file)? {
        return Err(super::unsupported("invalid sandbox lease file"));
    }
    Ok(file)
}
impl Profile {
    /// Recover only a previously acquired profile bound to this exact host directory.
    pub(super) fn acquire(
        root: &Path,
        identity: &str,
        mut lease: std::fs::File,
    ) -> io::Result<Self> {
        use std::io::{Read, Seek, Write};
        let root = root
            .to_str()
            .ok_or_else(|| super::unsupported("non-Unicode sandbox directory"))?;
        let legacy = format!("corin-v1\n{identity}\n{root}");
        let prefix = format!("corin-v2\n{identity}\n{root}\n");
        let mut previous = String::new();
        Read::take(&mut lease, 65536).read_to_string(&mut previous)?;
        let name = wide(format!("Corin.Offline.{identity}"))?;
        let old_nonce = previous
            .strip_prefix(&prefix)
            .filter(|v| v.len() == 32 && v.bytes().all(|c| c.is_ascii_hexdigit()));
        let nonce = match old_nonce {
            Some(n) => n.to_owned(),
            None => random_id()?,
        };
        let description = wide(format!("Corin.{nonce}"))?;
        let legacy_owner = previous == legacy;
        let expected = if legacy_owner { &name } else { &description };
        if let Some(matches) = profile_matches(identity, expected)? {
            if !matches || (!legacy_owner && old_nonce.is_none()) {
                return Err(io::Error::other(
                    "AppContainer is owned by another workspace",
                ));
            }
            remove_profile(&name)?;
        }
        if old_nonce.is_none() {
            lease.rewind()?;
            lease.set_len(0)?;
            lease.write_all(format!("{prefix}{nonce}").as_bytes())?;
            lease.sync_all()?;
        }
        let mut sid = null_mut();
        let hr = unsafe {
            CreateAppContainerProfile(
                name.as_ptr(),
                name.as_ptr(),
                description.as_ptr(),
                null(),
                0,
                &mut sid,
            )
        };
        if hr < 0 {
            return Err(io::Error::other(format!(
                "AppContainer profile unavailable (0x{hr:08x})"
            )));
        }
        drop(Sid(sid));
        Ok(Self {
            name,
            _lease: lease,
        })
    }
}
impl Drop for Profile {
    fn drop(&mut self) {
        if remove_profile(&self.name).is_ok() {
            let _ = self._lease.set_len(0);
        }
    }
}

fn remove_profile(name: &[u16]) -> io::Result<()> {
    let hr = unsafe { DeleteAppContainerProfile(name.as_ptr()) };
    if hr >= 0 || matches!(hr as u32, 0x80070490 | 0x80070002 | 0x80070003) {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "cannot remove AppContainer: {hr:#x}"
    )))
}

/// Query before creation because even ERROR_ALREADY_EXISTS can change the description.
/// The returned strings and SIDs are borrowed only until NetworkIsolationFreeAppContainers.
fn profile_matches(identity: &str, description: &[u16]) -> io::Result<Option<bool>> {
    use windows_sys::Win32::NetworkManagement::WindowsFirewall::{
        NetworkIsolationEnumAppContainers, NetworkIsolationFreeAppContainers,
    };
    let sid = package(identity)?;
    let user = token_info(&token(unsafe { GetCurrentProcess() })?, TokenUser)?;
    let owner = unsafe { (*user.as_ptr().cast::<TOKEN_USER>()).User.Sid };
    let mut count = 0;
    let mut list = null_mut();
    unsafe {
        let status = NetworkIsolationEnumAppContainers(0, &mut count, &mut list);
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        if list.is_null() {
            return Ok(None);
        }
        let found = (0..count as usize).find_map(|i| {
            let item = &*list.add(i);
            if item.appContainerSid.is_null()
                || item.userSid.is_null()
                || EqualSid(item.appContainerSid.cast(), sid.0) == 0
                || EqualSid(item.userSid.cast(), owner) == 0
            {
                return None;
            }
            Some(
                !item.description.is_null()
                    && description
                        .iter()
                        .enumerate()
                        .all(|(j, c)| *item.description.add(j) == *c),
            )
        });
        NetworkIsolationFreeAppContainers(list);
        Ok(found)
    }
}

fn random_id() -> io::Result<String> {
    let mut random = [0u8; 16];
    let status = unsafe {
        BCryptGenRandom(
            null_mut(),
            random.as_mut_ptr(),
            16,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status != 0 {
        return Err(io::Error::other("cannot create sandbox identity"));
    }
    Ok(format!("{:032x}", u128::from_le_bytes(random)))
}
fn package(identity: &str) -> io::Result<Sid> {
    let mut sid = null_mut();
    let name = wide(format!("Corin.Offline.{identity}"))?;
    let result = unsafe { DeriveAppContainerSidFromAppContainerName(name.as_ptr(), &mut sid) };
    if result < 0 {
        return Err(io::Error::from_raw_os_error(result));
    }
    Ok(Sid(sid))
}
fn sid_text(sid: PSID) -> io::Result<String> {
    unsafe {
        let mut ptr = null_mut();
        ok(ConvertSidToStringSidW(sid, &mut ptr))?;
        let _s = Local(ptr.cast());
        let mut n = 0;
        while *ptr.add(n) != 0 {
            n += 1;
        }
        Ok(String::from_utf16_lossy(std::slice::from_raw_parts(ptr, n)))
    }
}
fn token(process: HANDLE) -> io::Result<OwnedHandle> {
    let mut raw = null_mut();
    unsafe {
        ok(OpenProcessToken(process, TOKEN_QUERY, &mut raw))?;
        Ok(OwnedHandle::from_raw_handle(raw))
    }
}
fn token_info(handle: &OwnedHandle, class: TOKEN_INFORMATION_CLASS) -> io::Result<Vec<usize>> {
    let mut len = 0;
    unsafe {
        GetTokenInformation(handle.as_raw_handle(), class, null_mut(), 0, &mut len);
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut data = vec![0usize; (len as usize).div_ceil(size_of::<usize>())];
        ok(GetTokenInformation(
            handle.as_raw_handle(),
            class,
            data.as_mut_ptr().cast(),
            len,
            &mut len,
        ))?;
        Ok(data)
    }
}

fn make_dir(path: &Path, sddl: &str) -> io::Result<()> {
    let name = wide(path)?;
    let mut desc = null_mut();
    unsafe {
        ok(ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide(sddl)?.as_ptr(),
            SDDL_REVISION_1,
            &mut desc,
            null_mut(),
        ))?;
        let _guard = Local(desc);
        let sa = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: desc,
            bInheritHandle: 0,
        };
        ok(CreateDirectoryW(name.as_ptr(), &sa))
    }
}

pub(super) fn validate_volume(path: &Path) -> io::Result<()> {
    const DRIVE_FIXED: u32 = 3;
    const FILE_PERSISTENT_ACLS: u32 = 8;
    let mut volume = vec![0u16; 32768];
    let mut flags = 0;
    unsafe {
        ok(GetVolumePathNameW(
            wide(path)?.as_ptr(),
            volume.as_mut_ptr(),
            volume.len() as u32,
        ))?;
        if GetDriveTypeW(volume.as_ptr()) != DRIVE_FIXED {
            return Err(super::unsupported("sandbox requires a local fixed volume"));
        }
        ok(GetVolumeInformationW(
            volume.as_ptr(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            &mut flags,
            null_mut(),
            0,
        ))?;
    }
    if flags & FILE_PERSISTENT_ACLS == 0 {
        return Err(super::unsupported("sandbox requires persistent ACLs"));
    }
    Ok(())
}

pub(super) fn provision(root: &Path) -> io::Result<()> {
    let absolute = std::path::absolute(root)?;
    let parent = absolute
        .parent()
        .ok_or_else(|| super::unsupported("sandbox requires a new directory"))?;
    validate_volume(&parent.canonicalize()?)?;
    let identity = random_id()?;
    let sid = sid_text(package(&identity)?.0)?;
    let user = token_info(&token(unsafe { GetCurrentProcess() })?, TokenUser)?;
    let owner = sid_text(unsafe { (*user.as_ptr().cast::<TOKEN_USER>()).User.Sid })?;
    let host = format!("D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;{owner})");
    make_dir(root, &host)?;
    make_dir(&root.join("bin"), &format!("{host}(A;OICI;GRGX;;;{sid})"))?;
    make_dir(
        &root.join("work"),
        &format!("{host}(A;OICI;0x1201bf;;;{sid})(A;OICIIO;0x1301bf;;;{sid})"),
    )?;
    std::fs::write(root.join("identity"), identity)
}

struct Attributes {
    storage: Vec<usize>,
}
impl Attributes {
    fn ptr(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.storage.as_mut_ptr().cast()
    }
    fn new() -> io::Result<Self> {
        let mut len = 0;
        unsafe {
            InitializeProcThreadAttributeList(null_mut(), 2, 0, &mut len);
            if len == 0 {
                return Err(io::Error::last_os_error());
            }
            let mut storage = vec![0usize; len.div_ceil(size_of::<usize>())];
            ok(InitializeProcThreadAttributeList(
                storage.as_mut_ptr().cast(),
                2,
                0,
                &mut len,
            ))?;
            Ok(Self { storage })
        }
    }
    unsafe fn set<T>(&mut self, key: u32, data: &T) -> io::Result<()> {
        ok(UpdateProcThreadAttribute(
            self.ptr(),
            0,
            key as usize,
            std::ptr::from_ref(data).cast(),
            size_of::<T>(),
            null_mut(),
            null(),
        ))
    }
}
impl Drop for Attributes {
    fn drop(&mut self) {
        unsafe {
            DeleteProcThreadAttributeList(self.ptr());
        }
    }
}

fn pipe(input: bool) -> io::Result<(OwnedHandle, OwnedHandle)> {
    let (mut r, mut w) = (null_mut(), null_mut());
    unsafe {
        ok(CreatePipe(&mut r, &mut w, null(), 0))?;
        let r = OwnedHandle::from_raw_handle(r);
        let w = OwnedHandle::from_raw_handle(w);
        let pair = if input { (r, w) } else { (w, r) };
        ok(SetHandleInformation(
            pair.0.as_raw_handle(),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAG_INHERIT,
        ))?;
        Ok(pair)
    }
}

fn command_line(exe: &Path, cmd: &Command) -> io::Result<Vec<u16>> {
    let mut line = Vec::new();
    for arg in std::iter::once(exe.as_os_str()).chain(cmd.get_args()) {
        if !line.is_empty() {
            line.push(32);
        }
        line.push(34);
        let mut slashes = 0;
        for ch in arg.encode_wide() {
            if ch == 0 {
                return Err(super::unsupported("embedded NUL in argument"));
            }
            if ch == 92 {
                slashes += 1;
                continue;
            }
            let count = if ch == 34 { slashes * 2 + 1 } else { slashes };
            line.extend(std::iter::repeat_n(92, count));
            slashes = 0;
            line.push(ch);
        }
        line.extend(std::iter::repeat_n(92, slashes * 2));
        line.push(34);
    }
    line.push(0);
    Ok(line)
}

fn profile_local_app_data(sid: PSID) -> io::Result<std::path::PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    #[link(name = "ole32")]
    extern "system" {
        fn CoTaskMemFree(ptr: *mut c_void);
    }
    let mut path = null_mut();
    let text = wide(sid_text(sid)?)?;
    unsafe {
        let status = Isolation::GetAppContainerFolderPath(text.as_ptr(), &mut path);
        if status < 0 || path.is_null() {
            return Err(io::Error::other(format!(
                "cannot locate AppContainer storage: {status:#x}"
            )));
        }
        let mut n = 0;
        while *path.add(n) != 0 {
            n += 1;
        }
        let profile = std::path::PathBuf::from(std::ffi::OsString::from_wide(
            std::slice::from_raw_parts(path, n),
        ));
        CoTaskMemFree(path.cast());
        profile
            .ancestors()
            .find(|p| {
                p.file_name()
                    .is_some_and(|s| s.eq_ignore_ascii_case("Packages"))
            })
            .and_then(Path::parent)
            .map(Path::to_owned)
            .ok_or_else(|| super::unsupported("invalid AppContainer storage path"))
    }
}

fn environment(work: &Path, sid: PSID) -> io::Result<Vec<u16>> {
    let storage = profile_local_app_data(sid)?;
    let root =
        std::env::var_os("SystemRoot").ok_or_else(|| super::unsupported("missing SystemRoot"))?;
    let root = Path::new(&root);
    let system = root.join("System32");
    let mut block = Vec::new();
    for (key, value) in [
        ("ComSpec", system.join("cmd.exe").as_path()),
        ("LOCALAPPDATA", storage.as_path()),
        ("PATH", &system),
        ("SystemRoot", root),
        ("TEMP", work),
        ("TMP", work),
        ("USERPROFILE", work),
        ("WINDIR", root),
    ] {
        block.extend(format!("{key}=").encode_utf16());
        block.extend(wide(value)?);
    }
    block.push(0);
    Ok(block)
}

pub(super) fn spawn(
    profile: std::sync::Arc<Profile>,
    identity: &str,
    exe: &Path,
    cmd: &Command,
    work: &Path,
) -> io::Result<SuspendedChild> {
    let sid = package(identity)?;
    let security = SECURITY_CAPABILITIES {
        AppContainerSid: sid.0,
        Capabilities: null_mut(),
        CapabilityCount: 0,
        Reserved: 0,
    };
    let (input, stdin) = pipe(true)?;
    let (output, stdout) = pipe(false)?;
    let (error, stderr) = pipe(false)?;
    let handles = [
        input.as_raw_handle(),
        output.as_raw_handle(),
        error.as_raw_handle(),
    ];
    let mut attrs = Attributes::new()?;
    let mut line = command_line(exe, cmd)?;
    let env = environment(work, sid.0)?;
    let cwd = wide(work)?;
    let app = wide(exe)?;
    unsafe {
        attrs.set(PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES, &security)?;
        attrs.set(PROC_THREAD_ATTRIBUTE_HANDLE_LIST, &handles)?;
        let mut start: STARTUPINFOEXW = zeroed();
        start.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        start.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        start.StartupInfo.hStdInput = handles[0];
        start.StartupInfo.hStdOutput = handles[1];
        start.StartupInfo.hStdError = handles[2];
        start.lpAttributeList = attrs.ptr();
        let mut info = zeroed();
        ok(CreateProcessW(
            app.as_ptr(),
            line.as_mut_ptr(),
            null(),
            null(),
            1,
            EXTENDED_STARTUPINFO_PRESENT
                | CREATE_SUSPENDED
                | CREATE_UNICODE_ENVIRONMENT
                | CREATE_NO_WINDOW,
            env.as_ptr().cast(),
            cwd.as_ptr(),
            &start.StartupInfo,
            &mut info,
        ))
        .map_err(|e| {
            io::Error::other(format!(
                "AppContainer CreateProcessW {}: {e}",
                exe.display()
            ))
        })?;
        let child = SuspendedChild {
            lease: Some(profile),
            process: OwnedHandle::from_raw_handle(info.hProcess),
            thread: OwnedHandle::from_raw_handle(info.hThread),
            pid: info.dwProcessId,
            stdin: Some(stdin.into()),
            stdout: Some(stdout.into()),
            stderr: Some(stderr.into()),
        };
        drop(attrs);
        drop(input);
        drop(output);
        drop(error);
        let actual = token_info(&token(child.process.as_raw_handle())?, TokenAppContainerSid)?;
        let actual = (*actual.as_ptr().cast::<TOKEN_APPCONTAINER_INFORMATION>()).TokenAppContainer;
        if actual.is_null() || EqualSid(actual, sid.0) == 0 {
            return Err(super::unsupported(
                "child has incorrect AppContainer identity",
            ));
        }
        Ok(child)
    }
}

pub(super) fn single_link(file: &std::fs::File) -> io::Result<bool> {
    use windows_sys::Win32::Storage::FileSystem::GetFileInformationByHandle;
    unsafe {
        let mut info = zeroed();
        ok(GetFileInformationByHandle(file.as_raw_handle(), &mut info))?;
        Ok(info.nNumberOfLinks == 1
            && info.dwFileAttributes
                & windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT
                == 0)
    }
}
