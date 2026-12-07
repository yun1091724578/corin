//! `#[cordis::config]`（M6）：typed 配置。
//!
//! 生成 serde 派生 + 两个方法：
//! - `parse(raw) -> Result<Self, ValidationError>`：失败是内核的 `invalid config:` 形状，
//!   于是配置错误在**挂载期**被报出来（配合 `#[cordis::plugin(config(Type))]`）；
//! - `to_config(&self) -> Result<Config, ValidationError>`：序列化回 JSON（volatile 快照、日志、测试往返都用得上）。
//!
//! serde 的路径经 `::cordis::serde` 走（sdk 门面再导出），所以用户 crate 只需要一条依赖。

use proc_macro2::TokenStream;
use quote::quote;
use syn::ItemStruct;

use crate::attr;

pub fn config(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    attr::expect_empty(args, "cordis::config")?;
    let item: ItemStruct = syn::parse2(item)?;
    if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            &item.generics,
            "配置类型不能带泛型参数或 where 子句（它要被 JSON 解出来）",
        ));
    }
    let ident = item.ident.clone();
    let struct_rename_all = parse_struct_rename_all(&item.attrs);
    let named: Vec<(Vec<String>, syn::Type)> = match &item.fields {
        syn::Fields::Named(fields) => fields
            .named
            .iter()
            .filter(|field| !should_skip_probe(&field.attrs))
            .filter_map(|field| {
                field.ident.as_ref().map(|ident| {
                    let raw_name = ident.to_string();
                    let base = raw_name.strip_prefix("r#").unwrap_or(&raw_name);
                    let keys = collect_probe_keys(base, &field.attrs, struct_rename_all.as_deref());
                    (keys, field.ty.clone())
                })
            })
            .collect(),
        _ => Vec::new(),
    };
    // 逐字段体检（只在 serde 已经失败之后跑）：`from_value` 的错误里没有字段名（没有路径
    // 信息），而"哪个字段错了"是配置诊断最要紧的一半。第一个解不出来的字段进 issues。
    let field_probes = named.iter().map(|(keys, ty)| {
        let checks = keys.iter().map(|key| {
            quote! {
                if issues.is_empty() {
                    if let ::core::option::Option::Some(value) = fields.get(#key) {
                        if let ::core::result::Result::Err(field_err) =
                            ::cordis::serde_json::from_value::<#ty>(value.clone())
                        {
                            issues.push(::std::format!("{}: {field_err}", #key));
                        }
                    }
                }
            }
        });
        quote! { #(#checks)* }
    });
    let scan = if named.is_empty() {
        quote!()
    } else {
        quote! {
            if let ::cordis::core::Config::Object(fields) = &raw {
                #(#field_probes)*
            }
        }
    };
    Ok(quote! {
        #[derive(::cordis::serde::Serialize, ::cordis::serde::Deserialize)]
        #[serde(crate = "::cordis::serde")]
        #item

        impl #ident {
            /// 从 `Config`（JSON）解析。失败给 `ValidationError`——与 JS 的
            /// `invalid config:\n  - …` 同一形状，因此能在挂载期被报出来。
            ///
            /// 诊断优先给**字段级**的那一条（serde 自己的消息里没有字段名）；
            /// 字段级扫描说不出话来时（比如"缺字段"）才用 serde 的原话。
            pub fn parse(
                raw: ::cordis::core::Config,
            ) -> ::core::result::Result<Self, ::cordis::core::ValidationError> {
                match ::cordis::serde_json::from_value::<Self>(raw.clone()) {
                    ::core::result::Result::Ok(value) => ::core::result::Result::Ok(value),
                    ::core::result::Result::Err(err) => {
                        let mut issues: ::std::vec::Vec<::std::string::String> = ::std::vec::Vec::new();
                        #scan
                        if issues.is_empty() {
                            issues.push(err.to_string());
                        }
                        ::core::result::Result::Err(::cordis::core::ValidationError { issues })
                    }
                }
            }

            /// 序列化回 `Config`。
            pub fn to_config(
                &self,
            ) -> ::core::result::Result<::cordis::core::Config, ::cordis::core::ValidationError> {
                ::cordis::serde_json::to_value(self).map_err(|err| ::cordis::core::ValidationError {
                    issues: ::std::vec![::std::format!("配置序列化失败: {err}")],
                })
            }
        }
    })
}

fn parse_struct_rename_all(attrs: &[syn::Attribute]) -> Option<String> {
    for attr in attrs {
        if !attr.path().is_ident("serde") {
            continue;
        }
        let Ok(nested) = attr.parse_args_with(
            syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        ) else {
            continue;
        };
        for meta in nested {
            if let syn::Meta::NameValue(nv) = meta {
                if nv.path.is_ident("rename_all") {
                    if let syn::Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(s),
                        ..
                    }) = nv.value
                    {
                        return Some(s.value());
                    }
                }
            }
        }
    }
    None
}

fn collect_probe_keys(
    base: &str,
    attrs: &[syn::Attribute],
    rename_all: Option<&str>,
) -> Vec<String> {
    let mut rename = None;
    let mut aliases = Vec::new();
    for attr in attrs {
        if !attr.path().is_ident("serde") {
            continue;
        }
        let Ok(nested) = attr.parse_args_with(
            syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        ) else {
            continue;
        };
        for meta in nested {
            if let syn::Meta::NameValue(nv) = meta {
                if let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(s),
                    ..
                }) = nv.value
                {
                    if nv.path.is_ident("rename") {
                        rename = Some(s.value());
                    } else if nv.path.is_ident("alias") {
                        aliases.push(s.value());
                    }
                }
            }
        }
    }
    let primary = rename.unwrap_or_else(|| apply_rename_all(base, rename_all));
    let mut out = vec![primary];
    for alias in aliases {
        if !out.contains(&alias) {
            out.push(alias);
        }
    }
    out
}

fn apply_rename_all(name: &str, rule: Option<&str>) -> String {
    match rule {
        Some("camelCase") => {
            let mut out = String::new();
            let mut upper = false;
            for ch in name.chars() {
                if ch == '_' {
                    upper = !out.is_empty();
                } else if upper {
                    out.extend(ch.to_uppercase());
                    upper = false;
                } else {
                    out.push(ch);
                }
            }
            out
        }
        Some("PascalCase") => {
            let mut out = String::new();
            let mut upper = true;
            for ch in name.chars() {
                if ch == '_' {
                    upper = true;
                } else if upper {
                    out.extend(ch.to_uppercase());
                    upper = false;
                } else {
                    out.push(ch);
                }
            }
            out
        }
        Some("kebab-case") => name.replace('_', "-"),
        Some("SCREAMING_SNAKE_CASE") => name.to_ascii_uppercase(),
        Some("SCREAMING-KEBAB-CASE") => name.replace('_', "-").to_ascii_uppercase(),
        Some("lowercase") => name.to_ascii_lowercase(),
        Some("UPPERCASE") => name.to_ascii_uppercase(),
        _ => name.to_string(),
    }
}

/// 跳过无法直接 `serde_json::from_value::<#ty>` 探测的字段（如 `#[serde(skip)]`、
/// `#[serde(skip_deserializing)]`、`#[serde(with = "...")]`、`#[serde(deserialize_with = "...")]`）。
fn should_skip_probe(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        if !attr.path().is_ident("serde") {
            return false;
        }
        let Ok(nested) = attr.parse_args_with(
            syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        ) else {
            return false;
        };
        nested.iter().any(|meta| {
            let path = meta.path();
            path.is_ident("skip")
                || path.is_ident("skip_deserializing")
                || path.is_ident("with")
                || path.is_ident("deserialize_with")
                || path.is_ident("flatten")
        })
    })
}
