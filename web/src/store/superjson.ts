"use client";

import superjson from "superjson";
import type { PersistStorage, StorageValue } from "zustand/middleware";

/**
 * Gets an item from localStorage and deserializes it using superjson
 */
export const getItem = <T>(name: string): StorageValue<T> | null => {
  const str = typeof window === "undefined" ? null : localStorage.getItem(name);
  if (!str) return null;

  try {
    // Use more specific type assertions
    const parsed = JSON.parse(str) as {
      // biome-ignore lint/suspicious/noExplicitAny: superjson's JSON payload is untyped by design
      state: any;
      // biome-ignore lint/suspicious/noExplicitAny: superjson's meta payload is untyped by design
      meta: any;
    };

    return superjson.deserialize({
      json: parsed.state,
      meta: parsed.meta,
    });
  } catch (error) {
    console.error("Error deserializing store:", error);
    return null;
  }
};

/**
 * Serializes a value using superjson and stores it in localStorage
 */
export const setItem = <T>(name: string, value: StorageValue<T>): void => {
  if (typeof window !== "undefined") {
    const serialized = superjson.serialize(value);
    const str = JSON.stringify({
      state: serialized.json,
      meta: serialized.meta,
    });
    localStorage.setItem(name, str);
  }
};

/**
 * Removes an item from localStorage
 */
export const removeItem = (name: string): void => {
  if (typeof window !== "undefined") {
    localStorage.removeItem(name);
  }
};

/**
 * A storage object compatible with Zustand's persist middleware
 * that uses superjson for serialization/deserialization
 */
export const superjsonStorage = {
  getItem,
  setItem,
  removeItem,
  // biome-ignore lint/suspicious/noExplicitAny: one storage adapter serves every persisted store's state type
} as PersistStorage<any>;
