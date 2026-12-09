use std::borrow::Borrow;
use std::sync::Arc;

#[derive(Debug)]
pub struct Scope<K, V> {
    parent: Option<Arc<Scope<K, V>>>,
    entry: Option<(K, V)>,
}

impl<K: Eq, V> Scope<K, V> {
    pub fn root() -> Arc<Self> {
        Arc::new(Self {
            parent: None,
            entry: None,
        })
    }

    pub fn child(parent: &Arc<Self>, key: K, value: V) -> Arc<Self> {
        Arc::new(Self {
            parent: Some(parent.clone()),
            entry: Some((key, value)),
        })
    }

    pub fn get<Q: ?Sized + Eq>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        let mut cursor = Some(self);
        while let Some(scope) = cursor {
            if let Some((k, v)) = &scope.entry {
                if k.borrow() == key {
                    return Some(v);
                }
            }
            cursor = scope.parent.as_deref();
        }
        None
    }

    pub fn own<Q: ?Sized + Eq>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        match &self.entry {
            Some((k, v)) if k.borrow() == key => Some(v),
            _ => None,
        }
    }

    pub fn parent_arc(&self) -> Option<Arc<Self>> {
        self.parent.clone()
    }
}
