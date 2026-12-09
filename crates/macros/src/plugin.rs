use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{ItemStruct, Meta, Type};

use crate::attr;

fn validate_schema(text: &str) -> Result<(), String> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|err| format!("必须是合法 JSON：{err}"))?;
    if !value.is_object() {
        return Err("必须是 JSON 对象".to_string());
    }
    Ok(())
}

pub fn plugin(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let item: ItemStruct = syn::parse2(item)?;
    if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            &item.generics,
            "插件类型不能带泛型参数或 where 子句（注册表身份键要求它是具体类型）",
        ));
    }
    let ident = item.ident.clone();
    let mut name = ident.to_string();
    let mut version: Option<String> = None;
    let mut key: Option<String> = None;
    let mut inject: Vec<TokenStream> = Vec::new();
    let mut optional_inject: Vec<TokenStream> = Vec::new();
    let mut provision: Vec<TokenStream> = Vec::new();
    let mut volatile: Vec<TokenStream> = Vec::new();
    let mut schema: Option<String> = None;
    let mut config: Option<Type> = None;

    for meta in attr::metas(args)? {
        match &meta {
            Meta::NameValue(pair) if pair.path.is_ident("name") => name = attr::string_value(pair)?,
            Meta::NameValue(pair) if pair.path.is_ident("version") => {
                version = Some(attr::string_value(pair)?)
            }
            Meta::NameValue(pair) if pair.path.is_ident("key") => {
                key = Some(attr::string_value(pair)?)
            }
            Meta::NameValue(pair) if pair.path.is_ident("schema") => {
                let text = attr::string_value(pair)?;
                validate_schema(&text).map_err(|message| {
                    syn::Error::new_spanned(pair, format!("schema = \"…\" {message}"))
                })?;
                schema = Some(text);
            }
            Meta::List(list) if list.path.is_ident("inject") => inject = attr::list_entries(list)?,
            Meta::List(list) if list.path.is_ident("optional_inject") => {
                optional_inject = attr::list_entries(list)?
            }
            Meta::List(list) if list.path.is_ident("provision") => {
                provision = attr::list_entries(list)?
            }
            Meta::List(list) if list.path.is_ident("volatile") => {
                volatile = attr::list_entries(list)?
            }
            Meta::List(list) if list.path.is_ident("config") => {
                config = Some(list.parse_args::<Type>()?);
            }
            other => {
                return Err(syn::Error::new_spanned(
                    other,
                    "只认 `name = \"…\"` / `version = \"…\"` / `key = \"…\"` / `schema = \"…\"` / \
                     `inject(…)` / `optional_inject(…)` / `provision(…)` / `volatile(…)` / `config(Type)`",
                ))
            }
        }
    }

    let key_fn = key.map(|key| {
        quote! {
            fn key(&self) -> ::corin::core::PluginKey {
                ::std::sync::Arc::from(#key)
            }
        }
    });
    let version_fn = version.map(|version| {
        quote! {
            fn version(&self) -> ::core::option::Option<&str> {
                ::core::option::Option::Some(#version)
            }
        }
    });

    let schema_fn = schema.map(|schema| {
        quote! {
            fn config_schema(&self) -> ::core::option::Option<::std::string::String> {
                ::core::option::Option::Some((#schema).to_string())
            }
        }
    });

    let validate_fn = config.map(|config| {
        quote! {
            fn validate(
                &self,
                raw: ::corin::core::Config,
            ) -> ::core::result::Result<::corin::core::Config, ::corin::core::ValidationError> {
                let parsed = <#config>::parse(raw)?;
                parsed.to_config()
            }
        }
    });

    let apply_module = format_ident!("__corin_plugin_apply_{}", ident);
    Ok(quote! {
        #item

        #[doc(hidden)]
        #[allow(non_snake_case)]
        mod #apply_module {
            use super::#ident;

            pub(super) fn call(
                this: #ident,
                ctx: ::corin::core::Ctx,
                config: ::corin::core::Config,
            ) -> ::corin::core::BoxFuture<::corin::core::Result<()>> {
                ::std::boxed::Box::pin(async move { #ident::apply(&this, ctx, config).await })
            }
        }

        impl ::corin::core::Plugin for #ident {
            fn name(&self) -> &str {
                #name
            }

            #version_fn

            #key_fn

            fn inject(&self) -> ::corin::core::Inject {
                ::corin::core::Inject::of(&[#(#inject),*])
            }

            fn optional_inject(&self) -> ::std::vec::Vec<::std::string::String> {
                ::std::vec![#(#optional_inject.to_string()),*]
            }

            fn provision(&self) -> ::std::vec::Vec<::std::string::String> {
                ::std::vec![#(#provision.to_string()),*]
            }

            fn volatile_paths(&self) -> ::std::vec::Vec<::std::string::String> {
                ::std::vec![#(#volatile.to_string()),*]
            }

            #schema_fn

            #validate_fn

            fn apply(
                &self,
                ctx: ::corin::core::Ctx,
                config: ::corin::core::Config,
            ) -> ::corin::core::BoxFuture<::corin::core::Result<()>> {
                let this = ::std::clone::Clone::clone(self);
                #apply_module::call(this, ctx, config)
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::validate_schema;

    #[test]
    fn schema_must_be_a_json_object() {
        assert!(validate_schema(r#"{"type":"object"}"#).is_ok());
        assert!(validate_schema("[]").unwrap_err().contains("JSON 对象"));
        assert!(validate_schema("not-json")
            .unwrap_err()
            .contains("合法 JSON"));
    }
}
