/////////////////////////////////////////////////////////////////////////////
//  Copyright (c) 2025, 2026 CEA LIST.
//  
//  This program and the accompanying materials
//  are made available under the terms of the Apache License, Version 2.0
//  which accompanies this distribution, and is available at
//  https://www.apache.org/licenses/LICENSE-2.0
// 
//  SPDX-License-Identifier: Apache-2.0
//  
//  Contributors:
// Léo Olivier -  (CEA LIST) - Initial implementation
//
/////////////////////////////////////////////////////////////////////////////

#[cfg(not(feature = "sink"))]
use std::marker::PhantomData;

#[cfg(feature = "sink")]
use crate::state::{object_path::ObjectPath, sink::Sink};
use crate::{event::id::ResolvedEventId, state::sink::SinkCollector};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectPathMode {
    Owned,
    Delegated,
}

pub struct EffectContext<'a> {
    #[cfg(feature = "sink")]
    path: ObjectPath,
    #[cfg(feature = "sink")]
    sink: Option<&'a mut SinkCollector>,
    #[cfg(feature = "sink")]
    mode: EffectPathMode,
    #[cfg(not(feature = "sink"))]
    _marker: PhantomData<&'a mut SinkCollector>,
}

impl<'a> EffectContext<'a> {
    pub fn root(root: &'static str, sink: Option<&'a mut SinkCollector>) -> Self {
        #[cfg(feature = "sink")]
        {
            Self {
                path: ObjectPath::new(root),
                sink,
                mode: EffectPathMode::Owned,
            }
        }

        #[cfg(not(feature = "sink"))]
        {
            let _ = root;
            let _ = sink;
            Self {
                _marker: PhantomData,
            }
        }
    }

    pub fn silent() -> Self {
        Self::root("silent", None)
    }

    /// The path this context is currently at.
    ///
    /// For a log that walks its own tree rather than through `with_field` and
    /// friends: it opens its walker at this path and collects into
    /// [`sink_mut`](EffectContext::sink_mut).
    #[cfg(feature = "sink")]
    pub fn path(&self) -> &ObjectPath {
        &self.path
    }

    /// The collector this context writes to, when there is one.
    #[cfg(feature = "sink")]
    pub fn sink_mut(&mut self) -> Option<&mut SinkCollector> {
        self.sink.as_deref_mut()
    }

    pub fn is_owned(&self) -> bool {
        #[cfg(feature = "sink")]
        {
            self.mode == EffectPathMode::Owned
        }

        #[cfg(not(feature = "sink"))]
        {
            true
        }
    }

    pub fn create(&mut self) {
        #[cfg(feature = "sink")]
        self.collect(Sink::create(self.path.clone()));
    }

    pub fn create_typed(&mut self, kind: &'static str) {
        #[cfg(feature = "sink")]
        self.collect(Sink::create_typed(self.path.clone(), kind));

        #[cfg(not(feature = "sink"))]
        {
            let _ = kind;
        }
    }

    pub fn update(&mut self) {
        #[cfg(feature = "sink")]
        self.collect(Sink::update(self.path.clone()));
    }

    pub fn update_typed(&mut self, kind: &'static str) {
        #[cfg(feature = "sink")]
        self.collect(Sink::update_typed(self.path.clone(), kind));

        #[cfg(not(feature = "sink"))]
        {
            let _ = kind;
        }
    }

    pub fn delete(&mut self) {
        #[cfg(feature = "sink")]
        self.collect(Sink::delete(self.path.clone()));
    }

    pub fn with_owned<R>(&mut self, f: impl FnOnce(&mut EffectContext<'_>) -> R) -> R {
        #[cfg(feature = "sink")]
        {
            let path = self.path.clone();
            let mut child = self.child(path, EffectPathMode::Owned);
            f(&mut child)
        }

        #[cfg(not(feature = "sink"))]
        {
            f(self)
        }
    }

    pub fn with_delegated<R>(&mut self, f: impl FnOnce(&mut EffectContext<'_>) -> R) -> R {
        #[cfg(feature = "sink")]
        {
            let path = self.path.clone();
            let mut child = self.child(path, EffectPathMode::Delegated);
            f(&mut child)
        }

        #[cfg(not(feature = "sink"))]
        {
            f(self)
        }
    }

    pub fn with_field<R>(
        &mut self,
        name: &'static str,
        f: impl FnOnce(&mut EffectContext<'_>) -> R,
    ) -> R {
        #[cfg(feature = "sink")]
        {
            let path = self.path.clone().field(name);
            let mut child = self.child(path, EffectPathMode::Owned);
            f(&mut child)
        }

        #[cfg(not(feature = "sink"))]
        {
            let _ = name;
            f(self)
        }
    }

    pub fn with_list_element<R, I>(
        &mut self,
        id: impl FnOnce() -> I,
        f: impl FnOnce(&mut EffectContext<'_>) -> R,
    ) -> R
    where
        I: Into<ResolvedEventId>,
    {
        #[cfg(feature = "sink")]
        {
            let path = self.path.clone().list_element(id());
            let mut child = self.child(path, EffectPathMode::Owned);
            f(&mut child)
        }

        #[cfg(not(feature = "sink"))]
        {
            let _ = id;
            f(self)
        }
    }

    pub fn with_map_entry<R>(
        &mut self,
        key: impl FnOnce() -> String,
        f: impl FnOnce(&mut EffectContext<'_>) -> R,
    ) -> R {
        #[cfg(feature = "sink")]
        {
            let path = self.path.clone().map_entry(key());
            let mut child = self.child(path, EffectPathMode::Owned);
            f(&mut child)
        }

        #[cfg(not(feature = "sink"))]
        {
            let _ = key;
            f(self)
        }
    }

    pub fn with_variant<R>(
        &mut self,
        name: &'static str,
        f: impl FnOnce(&mut EffectContext<'_>) -> R,
    ) -> R {
        #[cfg(feature = "sink")]
        {
            let path = self.path.clone().variant(name);
            let mut child = self.child(path, EffectPathMode::Owned);
            f(&mut child)
        }

        #[cfg(not(feature = "sink"))]
        {
            let _ = name;
            f(self)
        }
    }

    #[cfg(feature = "sink")]
    fn collect(&mut self, sink: Sink) {
        if let Some(collector) = self.sink.as_deref_mut() {
            collector.collect(sink);
        }
    }

    #[cfg(feature = "sink")]
    fn child(&mut self, path: ObjectPath, mode: EffectPathMode) -> EffectContext<'_> {
        EffectContext {
            path,
            sink: self.sink.as_deref_mut(),
            mode,
        }
    }
}
