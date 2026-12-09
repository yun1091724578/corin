use proc_macro2::TokenStream;
use quote::quote;
use syn::{Expr, ExprLit, Ident, Lit, Meta, Token};

pub fn entry(expr: &Expr) -> syn::Result<TokenStream> {
    match expr {
        Expr::Path(expr_path)
            if expr_path.qself.is_none() && expr_path.path.get_ident().is_some() =>
        {
            let ident = expr_path.path.get_ident().expect("上面刚检查过");
            let text = ident.to_string();
            let looks_like_constant = text
                .chars()
                .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_');
            if looks_like_constant {
                let path = &expr_path.path;
                Ok(quote!(#path))
            } else {
                Ok(quote!(#text))
            }
        }
        Expr::Lit(ExprLit {
            lit: Lit::Str(text),
            ..
        }) => Ok(quote!(#text)),
        other => Ok(quote!(#other)),
    }
}

pub fn entries(tokens: TokenStream) -> syn::Result<Vec<TokenStream>> {
    let list = syn::parse::Parser::parse2(
        syn::punctuated::Punctuated::<Expr, Token![,]>::parse_terminated,
        tokens,
    )?;
    list.iter().map(entry).collect()
}

pub fn string_value(meta: &syn::MetaNameValue) -> syn::Result<String> {
    match &meta.value {
        Expr::Lit(ExprLit {
            lit: Lit::Str(text),
            ..
        }) => Ok(text.value()),
        other => Err(syn::Error::new_spanned(other, "这里需要字符串字面量")),
    }
}

pub fn u32_value(meta: &syn::MetaNameValue) -> syn::Result<u32> {
    match &meta.value {
        Expr::Lit(ExprLit {
            lit: Lit::Int(number),
            ..
        }) => number.base10_parse::<u32>(),
        other => Err(syn::Error::new_spanned(
            other,
            "这里需要整数（接口的 major 版本）",
        )),
    }
}

pub fn bool_value(meta: &syn::MetaNameValue) -> syn::Result<bool> {
    match &meta.value {
        Expr::Lit(ExprLit {
            lit: Lit::Bool(flag),
            ..
        }) => Ok(flag.value()),
        other => Err(syn::Error::new_spanned(
            other,
            "这里需要布尔字面量（true/false）",
        )),
    }
}

pub fn usize_value(meta: &syn::MetaNameValue) -> syn::Result<usize> {
    match &meta.value {
        Expr::Lit(ExprLit {
            lit: Lit::Int(number),
            ..
        }) => number.base10_parse::<usize>(),
        other => Err(syn::Error::new_spanned(other, "这里需要正整数（`usize`）")),
    }
}

pub fn expect_empty(args: TokenStream, macro_name: &str) -> syn::Result<()> {
    if args.is_empty() {
        return Ok(());
    }
    Err(syn::Error::new_spanned(
        args,
        format!("`{macro_name}` 不接受参数（声明都写在属性与条目上）"),
    ))
}

pub fn snake_case(ident: &Ident) -> String {
    let text = ident.to_string();
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    for (index, ch) in chars.iter().enumerate() {
        if ch.is_uppercase() {
            let prev = index.checked_sub(1).and_then(|i| chars.get(i)).copied();
            let next = chars.get(index + 1).copied();
            let boundary = index != 0
                && (prev.is_some_and(|p| p.is_lowercase() || p.is_ascii_digit())
                    || (prev.is_some_and(|p| p.is_uppercase())
                        && next.is_some_and(|n| n.is_lowercase())));
            if boundary {
                out.push('_');
            }
            out.extend(ch.to_lowercase());
        } else {
            out.push(*ch);
        }
    }
    out
}

pub fn screaming_snake(ident: &Ident) -> Ident {
    Ident::new(&snake_case(ident).to_uppercase(), ident.span())
}

pub fn metas(args: TokenStream) -> syn::Result<Vec<Meta>> {
    let list = syn::parse::Parser::parse2(
        syn::punctuated::Punctuated::<Meta, Token![,]>::parse_terminated,
        args,
    )?;
    Ok(list.into_iter().collect())
}

pub fn list_entries(list: &syn::MetaList) -> syn::Result<Vec<TokenStream>> {
    entries(list.tokens.clone())
}
