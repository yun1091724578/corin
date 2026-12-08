@echo off
rem 便捷入口：等价于 `cargo.cmd test --workspace <额外参数>`。
rem 例：
rem   run-tests.cmd --offline
rem   run-tests.cmd --offline -p rust-cordis-core
rem   run-tests.cmd --offline -- --nocapture
call "%~dp0cargo.cmd" test --workspace %*
