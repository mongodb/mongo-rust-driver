pub(crate) mod internal;
pub(crate) mod test;

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::{
    parse_quote,
    punctuated::Punctuated,
    Attribute,
    Data,
    DeriveInput,
    Expr,
    ExprLit,
    Fields,
    GenericParam,
    Generics,
    Ident,
    Lifetime,
    LifetimeParam,
    Lit,
    LitStr,
    Meta,
    Token,
    Type,
};

fn into_output(result: syn::Result<TokenStream>) -> proc_macro::TokenStream {
    match result {
        Ok(tokens) => tokens.into(),
        Err(e) => e.into_compile_error().into(),
    }
}

fn retain_serde_attrs(attrs: &mut Vec<Attribute>) {
    attrs.retain(|attr| attr.path().is_ident("serde"));
}

/// Generate an expression that converts between the two types. The types must have the same shape.
fn convert(data: &Data, from: &TokenStream, to: &TokenStream) -> TokenStream {
    let arms: Vec<_> = match data {
        Data::Struct(data) => {
            let bindings = bindings(&data.fields);
            vec![quote!(#from #bindings => #to #bindings)]
        }
        Data::Enum(data) => data
            .variants
            .iter()
            .map(|variant| {
                let ident = &variant.ident;
                let bindings = bindings(&variant.fields);
                quote!(#from::#ident #bindings => #to::#ident #bindings)
            })
            .collect(),
        Data::Union(_) => unreachable!("unions are rejected before conversion"),
    };
    quote! {
        match __value {
            #(#arms,)*
        }
    }
}

/// Generates tokens that are valid both as a pattern binding every field and as an expression
/// constructing a value from those bindings.
fn bindings(fields: &Fields) -> TokenStream {
    match fields {
        Fields::Named(named) => {
            let fields = named.named.iter().enumerate().map(|(i, field)| {
                let ident = &field.ident;
                let binding = format_ident!("__field{}", i);
                quote!(#ident: #binding)
            });
            quote!({ #(#fields),* })
        }
        Fields::Unnamed(unnamed) => {
            let bindings = (0..unnamed.unnamed.len()).map(|i| format_ident!("__field{}", i));
            quote!((#(#bindings),*))
        }
        Fields::Unit => quote!(),
    }
}

/// The pieces needed to implement a serde trait for a type via a private mirror of it.
struct MirrorImpl {
    /// The mirror definition, deriving the corresponding serde trait, plus any supporting items.
    items: TokenStream,
    /// The original type's generics, extended with whatever the impl needs.
    generics: Generics,
    /// The body of the impl's method.
    body: TokenStream,
}

/// Implements serialization via a mirror that borrows each field of the original value.
fn serialize_mirror(input: &DeriveInput) -> syn::Result<MirrorImpl> {
    let name = &input.ident;
    let mirror_name = Ident::new("__SerializeMirror", Span::call_site());
    let lifetime = Lifetime::new("'__mirror", Span::call_site());

    let has_fields = match &input.data {
        Data::Struct(data) => !data.fields.is_empty(),
        Data::Enum(data) => data.variants.iter().any(|v| !v.fields.is_empty()),
        Data::Union(_) => false,
    };
    let (mut mirror, helpers) = mirror(
        input,
        &mirror_name,
        Direction::Serialize,
        has_fields.then_some(&lifetime),
    )?;

    let mut generics = input.generics.clone();
    if has_fields {
        mirror.generics.params.insert(0, parse_quote!(#lifetime));
    }
    let (_, mirror_ty_generics, _) = mirror.generics.split_for_impl();
    let bound = if has_fields {
        parse_quote!(for<#lifetime> #mirror_name #mirror_ty_generics: ::serde::Serialize)
    } else {
        parse_quote!(#mirror_name #mirror_ty_generics: ::serde::Serialize)
    };
    generics.make_where_clause().predicates.push(bound);

    let convert = convert(&input.data, &quote!(#name), &quote!(#mirror_name));

    Ok(MirrorImpl {
        items: quote! {
            // Fields or variants that serde skips are never read.
            #[allow(dead_code)]
            #[derive(::serde::Serialize)]
            #mirror

            #helpers
        },
        generics,
        body: quote! {
            let __value = self;
            let __mirror = #convert;
            ::serde::Serialize::serialize(&__mirror, serializer)
        },
    })
}

/// Implements deserialization via an owned mirror of the original type.
fn deserialize_mirror(input: &DeriveInput) -> syn::Result<MirrorImpl> {
    let name = &input.ident;
    let mirror_name = Ident::new("__DeserializeMirror", Span::call_site());
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let (mut mirror, helpers) = mirror(input, &mirror_name, Direction::Deserialize, None)?;
    let default_fn = Ident::new("__mirror_default", Span::call_site());
    let default_fn_str = LitStr::new(&default_fn.to_string(), Span::call_site());
    let default_impl = match find_container_default(&mut mirror.attrs, &default_fn_str)? {
        None => quote!(),
        Some(ContainerDefault::Trait) => {
            let convert = convert(&input.data, &quote!(#name), &quote!(Self));
            let mut generics = input.generics.clone();
            generics
                .make_where_clause()
                .predicates
                .push(parse_quote!(#name #ty_generics: ::std::default::Default));
            let (_, _, default_where_clause) = generics.split_for_impl();
            quote! {
                impl #impl_generics ::std::default::Default for #mirror_name #ty_generics
                    #default_where_clause
                {
                    fn default() -> Self {
                        let __value: #name #ty_generics = ::std::default::Default::default();
                        #convert
                    }
                }
            }
        }
        Some(ContainerDefault::Path(path)) => {
            let convert = convert(&input.data, &quote!(#name), &quote!(#mirror_name));
            quote! {
                fn #default_fn #impl_generics () -> #mirror_name #ty_generics #where_clause {
                    let __value: #name #ty_generics = #path();
                    #convert
                }
            }
        }
    };

    let convert = convert(&input.data, &quote!(#mirror_name), &quote!(Self));

    let mut generics = input.generics.clone();
    generics.params.insert(0, parse_quote!('de));
    generics
        .make_where_clause()
        .predicates
        .push(parse_quote!(#mirror_name #ty_generics: ::serde::Deserialize<'de>));

    Ok(MirrorImpl {
        items: quote! {
            // Fields or variants that serde skips are never constructed.
            #[allow(dead_code)]
            #[derive(::serde::Deserialize)]
            #mirror

            #default_impl

            #helpers
        },
        generics,
        body: quote! {
            let __value = <#mirror_name #ty_generics as ::serde::Deserialize<'de>>::deserialize(
                deserializer,
            )?;
            ::std::result::Result::Ok(#convert)
        },
    })
}

/// Creates a private copy of the input type with the given name that has only `#[serde(...)]`
/// attributes, suitable for passing to the serde derives. If a lifetime is given, each field's type
/// is replaced with a reference to it with that lifetime.
///
/// Fields are also annotated to use generated helpers that dispatch to the `Internal*` impl for the
/// field's type if one exists, or the serde impl otherwise; the helpers are returned alongside the
/// mirror.
fn mirror(
    input: &DeriveInput,
    mirror_name: &Ident,
    direction: Direction,
    borrow: Option<&Lifetime>,
) -> syn::Result<(DeriveInput, TokenStream)> {
    let mut mirror = input.clone();
    mirror.ident = mirror_name.clone();
    mirror.vis = syn::Visibility::Inherited;
    retain_serde_attrs(&mut mirror.attrs);
    let mut dispatch = Dispatch::new(input, direction);
    match &mut mirror.data {
        Data::Struct(data) => strip_fields(&mut data.fields, 0, dispatch.as_mut(), borrow),
        Data::Enum(data) => {
            for (index, variant) in data.variants.iter_mut().enumerate() {
                retain_serde_attrs(&mut variant.attrs);
                let dispatch = dispatch
                    .as_mut()
                    .filter(|dispatch| !dispatch.opts_out_for_field(&variant.attrs));
                strip_fields(&mut variant.fields, index, dispatch, borrow);
            }
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(input, "unions are not supported"));
        }
    }
    let helpers = dispatch
        .map(|dispatch| dispatch.helper_fns)
        .unwrap_or_default();
    Ok((mirror, helpers))
}

fn strip_fields(
    fields: &mut Fields,
    variant_index: usize,
    mut dispatch: Option<&mut Dispatch>,
    borrow: Option<&Lifetime>,
) {
    for (field_index, field) in fields.iter_mut().enumerate() {
        field.vis = syn::Visibility::Inherited;
        retain_serde_attrs(&mut field.attrs);
        if let Some(dispatch) = dispatch.as_deref_mut() {
            dispatch.add_field_helper(field, variant_index, field_index);
        }
        if let Some(lifetime) = borrow {
            let ty = &field.ty;
            field.ty = parse_quote!(&#lifetime #ty);
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Direction {
    Serialize,
    Deserialize,
}

impl Direction {
    /// Field or variant keys that mean serde shouldn't use the dispatch helper in this direction,
    /// either because the attributes already say how to handle the field or because it isn't
    /// handled at all.
    fn field_opt_out_keys(self) -> &'static [&'static str] {
        match self {
            Self::Serialize => &["with", "serialize_with", "skip", "skip_serializing"],
            Self::Deserialize => &[
                "with",
                "deserialize_with",
                "skip",
                "skip_deserializing",
                // Supporting the combination of a borrowed field with an InternalDeserialize
                // dispatch requires extra complexity; no type in the driver currently needs it,
                // but this should be unskipped and supported if a use case arises.
                "borrow",
            ],
        }
    }

    /// Container keys that mean serde doesn't use the fields in this direction.
    fn container_opt_out_keys(self) -> &'static [&'static str] {
        match self {
            Self::Serialize => &["into"], // try_into is not supported by serde
            Self::Deserialize => &["from", "try_from"],
        }
    }
}

/// Information for how a type's fields' serde implementations should be dispatched. If the
/// field's type implements one of our internal serde traits, that implementation is chosen;
/// otherwise, the serde trait implementation is chosen. This allows us to avoid adding
/// `[serde(with)]` annotations for all of our internal types.
struct Dispatch {
    direction: Direction,
    params: Vec<Ident>,
    lifetimes: Vec<LifetimeParam>,
    has_container_default: bool,
    helper_fns: TokenStream,
}

impl Dispatch {
    /// Returns `None` if the input's attributes mean its fields shouldn't use dispatch helpers in
    /// the given direction.
    fn new(input: &DeriveInput, direction: Direction) -> Option<Self> {
        // Leave attributes we can't parse for serde to report.
        let container_keys = serde_keys(&input.attrs)?;
        if direction
            .container_opt_out_keys()
            .iter()
            .any(|key| container_keys.iter().any(|k| k == key))
        {
            return None;
        }
        let has_container_default = container_keys.iter().any(|k| k == "default");
        let mut params = Vec::new();
        let mut lifetimes = Vec::new();
        for param in &input.generics.params {
            match param {
                GenericParam::Type(param) => params.push(param.ident.clone()),
                GenericParam::Const(param) => params.push(param.ident.clone()),
                GenericParam::Lifetime(param) => lifetimes.push(param.clone()),
            }
        }
        Some(Self {
            direction,
            params,
            lifetimes,
            has_container_default,
            helper_fns: TokenStream::new(),
        })
    }

    fn opts_out_for_field(&self, attrs: &[Attribute]) -> bool {
        match serde_keys(attrs) {
            Some(keys) => self
                .direction
                .field_opt_out_keys()
                .iter()
                .any(|key| keys.iter().any(|k| k == key)),
            // Leave attributes we can't parse for serde to report.
            None => true,
        }
    }

    /// Generates a helper for the field and annotates the field to use it, unless the field opts
    /// out.
    fn add_field_helper(
        &mut self,
        field: &mut syn::Field,
        variant_index: usize,
        field_index: usize,
    ) {
        if self.opts_out_for_field(&field.attrs) {
            return;
        }

        let ty = &field.ty;
        let mut mentions_lifetime = false;
        let mut mentions_param = false;
        visit_tokens(quote!(#ty), &mut |token| match token {
            proc_macro2::TokenTree::Punct(punct) if punct.as_char() == '\'' => {
                mentions_lifetime = true
            }
            proc_macro2::TokenTree::Ident(ident)
                if ident == "Self" || self.params.iter().any(|param| ident == param) =>
            {
                mentions_param = true
            }
            _ => {}
        });
        //
        if mentions_param || (self.direction == Direction::Deserialize && mentions_lifetime) {
            return;
        }

        match self.direction {
            Direction::Serialize => {
                let name = format_ident!("__serialize_field_{}_{}", variant_index, field_index);
                let lifetimes = &self.lifetimes;
                self.helper_fns.extend(quote! {
                    fn #name<#(#lifetimes,)* __S>(
                        __value: &#ty,
                        __serializer: __S,
                    ) -> ::std::result::Result<__S::Ok, __S::Error>
                    where
                        __S: ::serde::Serializer,
                    {
                        #[allow(unused_imports)]
                        use crate::serde_util::dispatch::{ViaInternalSer as _, ViaSerdeSer as _};
                        (&crate::serde_util::dispatch::Wrap(__value)).dispatch_serialize(__serializer)
                    }
                });
                let name = LitStr::new(&name.to_string(), Span::call_site());
                field
                    .attrs
                    .push(parse_quote!(#[serde(serialize_with = #name)]));
            }
            Direction::Deserialize => {
                let name = format_ident!("__deserialize_field_{}_{}", variant_index, field_index);
                self.helper_fns.extend(quote! {
                    fn #name<'de, __D>(
                        __deserializer: __D,
                    ) -> ::std::result::Result<#ty, __D::Error>
                    where
                        __D: ::serde::Deserializer<'de>,
                    {
                        #[allow(unused_imports)]
                        use crate::serde_util::dispatch::{ViaInternalDe as _, ViaSerdeDe as _};
                        (&crate::serde_util::dispatch::Marker::<#ty>::new())
                            .dispatch_deserialize(__deserializer)
                    }
                });
                let name = LitStr::new(&name.to_string(), Span::call_site());
                field
                    .attrs
                    .push(parse_quote!(#[serde(deserialize_with = #name)]));
                // serde only treats a missing `Option` field as `None` when it has no
                // `deserialize_with`, so restore that behavior explicitly. A container default
                // already covers missing fields, and default is ignored for flattened fields.
                // Optional fields whose types aren't detected by `is_option` need an explicit
                // `#[serde(default)]`.
                let keys = serde_keys(&field.attrs).unwrap_or_default();
                if is_option(ty)
                    && !self.has_container_default
                    && !keys.iter().any(|k| k == "default" || k == "flatten")
                {
                    field.attrs.push(parse_quote!(#[serde(default)]));
                }
            }
        }
    }
}

/// Returns the keys of the given `#[serde(...)]` attributes, or `None` if any can't be parsed.
fn serde_keys(attrs: &[Attribute]) -> Option<Vec<String>> {
    let mut keys = Vec::new();
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("serde")) {
        let metas = attr
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .ok()?;
        for meta in metas {
            if let Some(ident) = meta.path().get_ident() {
                keys.push(ident.to_string());
            }
        }
    }
    Some(keys)
}

/// Whether a type is an `Option`. Only `std::option::Option`, `core::option::Option`, and `Option`
///  are considered; any other `Option` type (e.g. a type alias) returns false. This method is
/// called to determine whether `[serde(default)]` should be added to a field, so an `Option`-like
/// type that is not detected here needs to add `[serde(default)]` explicitly.
fn is_option(ty: &Type) -> bool {
    match ty {
        Type::Path(syn::TypePath { qself: None, path }) => {
            let segments: Vec<_> = path.segments.iter().map(|s| &s.ident).collect();
            match segments.as_slice() {
                [option] => path.leading_colon.is_none() && *option == "Option",
                [krate, module, option] => {
                    (*krate == "std" || *krate == "core")
                        && *module == "option"
                        && *option == "Option"
                }
                _ => false,
            }
        }
        Type::Group(group) => is_option(&group.elem),
        Type::Paren(paren) => is_option(&paren.elem),
        _ => false,
    }
}

fn visit_tokens(tokens: TokenStream, f: &mut impl FnMut(&proc_macro2::TokenTree)) {
    for token in tokens {
        f(&token);
        if let proc_macro2::TokenTree::Group(group) = &token {
            visit_tokens(group.stream(), f);
        }
    }
}

enum ContainerDefault {
    /// `#[serde(default)]`
    Trait,
    /// `#[serde(default = "path")]`
    Path(syn::ExprPath),
}

/// Finds how default is specified for serde if it is specified. if #[serde(default = "path")] is
/// specified, replaces the path with the provided replacement.
fn find_container_default(
    attrs: &mut [Attribute],
    replacement: &LitStr,
) -> syn::Result<Option<ContainerDefault>> {
    let mut default = None;
    for attr in attrs {
        let mut metas = attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
        let mut changed = false;
        for meta in metas.iter_mut() {
            match meta {
                Meta::Path(p) if p.is_ident("default") => default = Some(ContainerDefault::Trait),
                Meta::NameValue(nv) if nv.path.is_ident("default") => {
                    let Expr::Lit(ExprLit {
                        lit: Lit::Str(path),
                        ..
                    }) = &nv.value
                    else {
                        return Err(syn::Error::new_spanned(
                            &nv.value,
                            "expected a string literal",
                        ));
                    };
                    default = Some(ContainerDefault::Path(path.parse()?));
                    nv.value = parse_quote!(#replacement);
                    changed = true;
                }
                _ => {}
            }
        }
        if changed {
            *attr = parse_quote!(#[serde(#metas)]);
        }
    }
    Ok(default)
}
