#![forbid(unsafe_code)]

//! Corin 过程宏层（DAG Tier 0，零运行时依赖）。
//!
//! 提供 `#[corin::service]`、`#[corin::service_impl]`、`#[corin::plugin]`、
//! `#[corin::config]` 与 `#[corin::events]` 编译期展开。

extern crate proc_macro;

use proc_macro::TokenStream;

mod attr;
mod config;
mod events;
mod plugin;
mod service;

fn finish(result: syn::Result<proc_macro2::TokenStream>) -> TokenStream {
    match result {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

#[proc_macro_attribute]
pub fn service(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(service::service(args.into(), input.into()))
}

#[proc_macro_attribute]
pub fn service_impl(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(service::service_impl(args.into(), input.into()))
}

#[proc_macro_attribute]
pub fn events(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(events::events(args.into(), input.into()))
}

#[proc_macro_attribute]
pub fn plugin(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(plugin::plugin(args.into(), input.into()))
}

#[proc_macro_attribute]
pub fn config(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(config::config(args.into(), input.into()))
}
