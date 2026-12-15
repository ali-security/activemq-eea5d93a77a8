/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.util;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 *
 */
public class FactoryFinder<T> {

    /**
     * The strategy that the FactoryFinder uses to find load and instantiate Objects
     * can be changed out by calling the
     * {@link org.apache.activemq.util.FactoryFinder#setObjectFactory(org.apache.activemq.util.FactoryFinder.ObjectFactory)}
     * method with a custom implementation of ObjectFactory.
     *
     * The default ObjectFactory is typically changed out when running in a specialized container
     * environment where service discovery needs to be done via the container system.  For example,
     * in an OSGi scenario.
     */
    public interface ObjectFactory {
        /**
         * @param path the full service path
         * @return
         */
        public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException;

    }

    /**
     * The default implementation of Object factory which works well in standalone applications.
     */
    protected static class StandaloneObjectFactory implements ObjectFactory {
        final ConcurrentMap<String, Class<?>> classMap = new ConcurrentHashMap<String, Class<?>>();

        @Override
        public Object create(final String path)
                throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
            throw new UnsupportedOperationException("Create is not supported without requiredType and allowed impls");
        }

        /**
         * Loads and instantiates the class named in the given service path, validating
         * it against the requiredType and the Set of allowed implementations before
         * it is instantiated.
         *
         * @param path the full service path
         * @param requiredType the requiredType any objects must implement
         * @param allowedImpls The set of allowed impls, null to allow any impl of requiredType
         * @return a newly created instance
         */
        @SuppressWarnings("unchecked")
        public <T> T create(String path, Class<T> requiredType, Set<Class<? extends T>> allowedImpls) throws InstantiationException, IllegalAccessException, ClassNotFoundException, IOException {
            Class<?> clazz = classMap.get(path);
            if (clazz == null) {
                clazz = loadClass(loadProperties(path));
                // no reason to cache if invalid so validate before caching
                validateClass(clazz, requiredType, allowedImpls);
                classMap.put(path, clazz);
            } else {
                // Validate again (even for previously cached classes) in case
                // a path is re-used with a different requiredType.
                // This object factory is static and shared by all factory finder instances by default,
                // so it would be possible (although probably a mistake) to use the same
                // path again with a different requiredType in a different FactoryFinder
                validateClass(clazz, requiredType, allowedImpls);
            }

            return (T) clazz.newInstance();
        }

        static public Class loadClass(Properties properties) throws ClassNotFoundException, IOException {
            return FactoryFinder.loadClass(properties.getProperty("class"));
        }

        static public Properties loadProperties(String uri) throws IOException {
            // lets try the thread context class loader first
            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            if (classLoader == null) {
                classLoader = StandaloneObjectFactory.class.getClassLoader();
            }
            InputStream in = classLoader.getResourceAsStream(uri);
            if (in == null) {
                in = FactoryFinder.class.getClassLoader().getResourceAsStream(uri);
                if (in == null) {
                    throw new IOException("Could not find factory class for resource: " + uri);
                }
            }

            // lets load the file
            BufferedInputStream reader = null;
            try {
                reader = new BufferedInputStream(in);
                Properties properties = new Properties();
                properties.load(reader);
                return properties;
            } finally {
                try {
                    reader.close();
                } catch (Exception e) {
                }
            }
        }
    }

    // ================================================================
    // Class methods and properties
    // ================================================================
    private static ObjectFactory objectFactory = new StandaloneObjectFactory();

    public static ObjectFactory getObjectFactory() {
        return objectFactory;
    }

    public static void setObjectFactory(ObjectFactory objectFactory) {
        FactoryFinder.objectFactory = objectFactory;
    }

    // ================================================================
    // Instance methods and properties
    // ================================================================
    private final String path;
    private final Class<T> requiredType;
    private final Set<Class<? extends T>> allowedImpls;

    /**
     * Creates a FactoryFinder that accepts any implementation class. Keys are
     * still validated so they cannot escape the configured directory.
     *
     * @param path The path to search for impls
     */
    @SuppressWarnings("unchecked")
    public FactoryFinder(String path) {
        this(path, (Class<T>) Object.class, null);
    }

    /**
     *
     * @param path The path to search for impls
     * @param requiredType Required interface type that any impl must implement
     * @param allowedImpls The list of allowed implementations. If null or asterisk
     * then all impls of the requiredType are allowed.
     */
    public FactoryFinder(String path, Class<T> requiredType, String allowedImpls) {
        this.path = Objects.requireNonNull(path);
        this.requiredType = Objects.requireNonNull(requiredType);
        this.allowedImpls = loadAllowedImpls(requiredType, allowedImpls);
    }

    @SuppressWarnings("unchecked")
    private static <T> Set<Class<? extends T>> loadAllowedImpls(Class<T> requiredType, String allowedImpls) {
        // If allowedImpls is either null or an asterisk (allow all wild card) then set to null so we don't filter
        // If allowedImpls is only an empty string we return an empty set meaning allow none
        // Otherwise split/trim all values
        if (allowedImpls == null || allowedImpls.equals("*")) {
            return null;
        }
        final Set<Class<? extends T>> impls = new HashSet<Class<? extends T>>();
        for (String s : allowedImpls.split("\\s*,\\s*")) {
            if (s.isEmpty()) {
                continue;
            }
            try {
                final Class<?> clazz = FactoryFinder.loadClass(s);
                if (!requiredType.isAssignableFrom(clazz)) {
                    throw new IllegalArgumentException(
                            "Class " + clazz + " is not assignable to " + requiredType);
                }
                impls.add((Class<? extends T>) clazz);
            } catch (ClassNotFoundException e) {
                throw new IllegalArgumentException(e);
            } catch (IOException e) {
                throw new IllegalArgumentException(e);
            }
        }
        return Collections.unmodifiableSet(impls);
    }

    /**
     * Creates a new instance of the given key
     *
     * @param key is the key to add to the path to find a text file containing
     *                the factory name
     * @return a newly created instance
     */
    @SuppressWarnings("unchecked")
    public T newInstance(String key) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        final String resolvedPath = resolvePath(key);
        final ObjectFactory factory = objectFactory;
        if (factory instanceof StandaloneObjectFactory) {
            return ((StandaloneObjectFactory) factory).create(resolvedPath, requiredType, allowedImpls);
        }
        // Custom (e.g. OSGi) object factories only expose the legacy create(String),
        // so validate the type of whatever they return.
        final Object instance = factory.create(resolvedPath);
        if (instance != null) {
            validateClass(instance.getClass(), requiredType, allowedImpls);
        }
        return (T) instance;
    }

    Set<Class<? extends T>> getAllowedImpls() {
        return allowedImpls;
    }

    Class<T> getRequiredType() {
        return requiredType;
    }

    String resolvePath(final String key) throws InstantiationException {
        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath = Paths.get(path).resolve(key).normalize();

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }

        // replace any backslashes with forward slashes (may happen in some Windows versions)
        return resolvedPath.toString().replace("\\", "/");
    }

    public static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }

    public static String buildAllowedImpls(Class<?>...classes) {
        Objects.requireNonNull(classes, "List of allowed classes may not be null");
        final StringBuilder sb = new StringBuilder();
        for (Class<?> clazz : classes) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(clazz.getName());
        }
        return sb.toString();
    }

    public static <T> void validateClass(Class<?> clazz, Class<T> requiredType,
            Set<Class<? extends T>> allowedImpls) throws InstantiationException {
        // Validate the loaded class is an allowed impl
        if (allowedImpls != null && !allowedImpls.contains(clazz)) {
            throw new InstantiationException("Class " + clazz + " is not an allowed implementation "
                    + "of type " + requiredType);
        }
        // Validate the loaded class is a subclass of the right type
        // The allowedImpls may not be used so also check requiredType. Even if set
        // generics can be erased and this is an extra safety check
        if (!requiredType.isAssignableFrom(clazz)) {
            throw new InstantiationException("Class " + clazz + " is not assignable to " + requiredType);
        }
    }

    static Class<?> loadClass(String className) throws ClassNotFoundException, IOException {
        if (className == null) {
            throw new IOException("Expected property is missing: class");
        }
        Class<?> clazz = null;
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader != null) {
            try {
                clazz = loader.loadClass(className);
            } catch (ClassNotFoundException e) {
                // ignore
            }
        }
        if (clazz == null) {
            clazz = FactoryFinder.class.getClassLoader().loadClass(className);
        }

        return clazz;
    }


}
