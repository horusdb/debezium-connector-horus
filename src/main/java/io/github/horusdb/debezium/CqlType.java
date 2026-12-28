/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A CQL type. A collection has the types of its elements, a tuple or a user-defined type those of its fields.
 *
 * @param name the type's name, such as {@code int}, or that of a user-defined type
 * @param fields the field names of a user-defined type, {@code null} for any other type
 */
record CqlType(String name, List<CqlType> args, List<String> fields) {

    boolean isUserType() {
        return fields != null;
    }

    /** Whether its values are JSON arrays or objects. */
    boolean isNested() {
        return isUserType() || !args.isEmpty() || name.equals("tuple");
    }

    /**
     * Parses a type as the change stream writes it, such as {@code map<text, frozen<list<int>>>}.
     *
     * @param userTypes the user-defined types it may use
     */
    static CqlType parse(String type, Map<String, CqlType> userTypes) {
        Parser p = new Parser(type, userTypes);
        CqlType out = p.type();
        if (p.at != type.length()) {
            throw p.bad();
        }
        return out;
    }

    /** All of the type, with the fields of user-defined types: two types are equal if their texts are. */
    @Override
    public String toString() {
        StringBuilder b = new StringBuilder();
        if (isUserType()) {
            b.append('"').append(name.replace("\"", "\"\"")).append("\"{");
            for (int i = 0; i < args.size(); i++) {
                b.append(i > 0 ? ", " : "").append('"').append(fields.get(i).replace("\"", "\"\"")).append("\" ").append(args.get(i));
            }
            return b.append('}').toString();
        }
        b.append(name);
        for (int i = 0; i < args.size(); i++) {
            b.append(i > 0 ? ", " : "<").append(args.get(i));
        }
        return args.isEmpty() ? b.toString() : b.append('>').toString();
    }

    private static final class Parser {
        private final String text;
        private final Map<String, CqlType> userTypes;
        private int at;

        Parser(String text, Map<String, CqlType> userTypes) {
            this.text = text;
            this.userTypes = userTypes;
        }

        CqlType type() {
            boolean quoted = is('"');
            String name = quoted ? quoted() : word();
            if (!is('<')) {
                CqlType user = userTypes.get(name);
                if (user != null) {
                    return user;
                }
                if (quoted || name.isEmpty()) {
                    throw bad();
                }
                return new CqlType(name, List.of(), null);
            }
            List<CqlType> args = new ArrayList<>();
            do {
                at++;
                while (is(' ')) {
                    at++;
                }
                args.add(type());
            } while (is(','));
            if (!is('>')) {
                throw bad();
            }
            at++;
            // How a value is stored does not matter to those who read it.
            return name.equals("frozen") ? args.get(0) : new CqlType(name, List.copyOf(args), null);
        }

        private boolean is(char c) {
            return at < text.length() && text.charAt(at) == c;
        }

        private String word() {
            int start = at;
            while (at < text.length() && "<>, ".indexOf(text.charAt(at)) < 0) {
                at++;
            }
            return text.substring(start, at);
        }

        private String quoted() {
            StringBuilder b = new StringBuilder();
            for (at++; at < text.length(); at++) {
                if (is('"') && (++at >= text.length() || text.charAt(at) != '"')) {
                    return b.toString();
                }
                b.append(text.charAt(at));
            }
            throw bad();
        }

        private IllegalArgumentException bad() {
            return new IllegalArgumentException("Not a CQL type: " + text);
        }
    }
}
