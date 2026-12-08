@echo off
rem Project-local cargo wrapper (pure ASCII so cmd.exe under GBK/CP936 parses cleanly).
rem
rem Uses an isolated CARGO_HOME (official sparse crates.io) and ASCII CARGO_TARGET_DIR
rem so non-ASCII workspace paths do not break GNU ld, without modifying global config.
rem
rem Usage:
rem   cargo.cmd test --workspace --offline
rem   cargo.cmd fetch
rem   cargo.cmd run -p modular-service-host
setlocal
if not defined CARGO_HOME set "CARGO_HOME=E:\corin-cache\cargo-home"
if not exist "%CARGO_HOME%" mkdir "%CARGO_HOME%"
rem Redirect target and temp dirs to ASCII paths on E: for GNU ld compatibility and to keep C: clean.
if not defined CARGO_TARGET_DIR set "CARGO_TARGET_DIR=E:\corin-cache\corin-target"
if not defined CORIN_TMP_DIR set "CORIN_TMP_DIR=E:\corin-cache\tmp"
if not exist "%CORIN_TMP_DIR%" mkdir "%CORIN_TMP_DIR%"
set "TEMP=%CORIN_TMP_DIR%"
set "TMP=%CORIN_TMP_DIR%"
rem Set CARGO_HTTP_PROXY / HTTPS_PROXY in your environment if a proxy is needed.
rem Avoid -C prefer-dynamic failures in windows-gnu proc-macro lib tests without external mingw.
if not defined RUSTFLAGS set "RUSTFLAGS=-C prefer-dynamic=no"
rem Always invoke cargo.exe (not bare `cargo`) to avoid recursing into cargo.cmd.
rem Add the active toolchain's self-contained binutils (dlltool.exe) to PATH for proc-macros.
set "CORIN_TOOLCHAIN="
set "CORIN_ARG=%~1"
if "%CORIN_ARG:~0,1%"=="+" set "CORIN_TOOLCHAIN=%CORIN_ARG:~1%"
if not defined CORIN_TOOLCHAIN if not defined RUSTUP_TOOLCHAIN (
  set "CORIN_PINNED_CH="
  if exist "%~dp0rust-toolchain.toml" (
    for /f "usebackq tokens=2 delims==" %%a in (`findstr /r /c:"^[ 	]*channel[ 	]*=" "%~dp0rust-toolchain.toml"`) do set "CORIN_PINNED_CH=%%a"
  )
  if defined CORIN_PINNED_CH (
    setlocal enabledelayedexpansion
    set "CH=!CORIN_PINNED_CH:"=!"
    set "CH=!CH: =!"
    set "RESOLVED_TC="
    set "RHOME=!RUSTUP_HOME!"
    if not defined RHOME set "RHOME=!USERPROFILE!\.rustup"
    if exist "!RHOME!\toolchains\!CH!-x86_64-pc-windows-gnu" (
      set "RESOLVED_TC=!CH!-x86_64-pc-windows-gnu"
    ) else if exist "!RHOME!\toolchains\stable-x86_64-pc-windows-gnu" (
      for /f "usebackq tokens=2" %%v in (`rustup run stable-x86_64-pc-windows-gnu rustc --version 2^>nul`) do (
        if "%%v"=="!CH!" set "RESOLVED_TC=stable-x86_64-pc-windows-gnu"
      )
    )
    for /f "delims=" %%t in ("!RESOLVED_TC!") do (
      endlocal
      set "RUSTUP_TOOLCHAIN=%%t"
    )
    if errorlevel 1 endlocal
  )
)
if defined CORIN_TOOLCHAIN (
  for /f "usebackq delims=" %%i in (`rustup run %CORIN_TOOLCHAIN% rustc --print sysroot 2^>nul`) do set "CORIN_SYSROOT=%%i"
) else (
  for /f "usebackq delims=" %%i in (`rustc.exe --print sysroot 2^>nul`) do set "CORIN_SYSROOT=%%i"
)
if exist "%CORIN_SYSROOT%\lib\rustlib\x86_64-pc-windows-gnu\bin\self-contained\dlltool.exe" set "PATH=%CORIN_SYSROOT%\lib\rustlib\x86_64-pc-windows-gnu\bin\self-contained;%PATH%"
cargo.exe %*
set "CORIN_EXIT_CODE=%ERRORLEVEL%"
endlocal & exit /b %CORIN_EXIT_CODE%
