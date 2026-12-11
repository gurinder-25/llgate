package com.gurinder.llgate.log;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class RequestLog {
    public enum Level { INFO, WARN, ERROR }

    private final String id;
    private final Map<String, Object> fields = Collections.synchronizedMap(new LinkedHashMap<>());
    private final List<String> notes = Collections.synchronizedList(new ArrayList<>());
    private volatile Level level = Level.INFO;
    private volatile boolean chosen = false;

    public RequestLog(String id) { this.id = id; }

    public String id() { return id; }

    public RequestLog put(String key, Object value) {
        fields.put(key, value);
        return this;
    }

    public void warn(String note)  { notes.add(note); chosen = true; raise(Level.WARN); }

    public void error(String note) { notes.add(note); chosen = true; raise(Level.ERROR); }

    public void raise(Level l) { if (l.ordinal() > level.ordinal()) level = l; }

    public Level level() { return level; }

    public boolean levelChosen() { return chosen; }

    public String line(String method, String path, String status, long ms) {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("%-4s %-11s %s", method, path, status));
        synchronized (fields) {
            fields.forEach((k, v) -> sb.append(' ').append(k).append('=').append(format(v)));
        }
        synchronized (notes) {
            notes.forEach(n -> sb.append(' ').append(n));
        }
        return sb.append(' ').append(ms).append("ms").toString();
    }

    private static String format(Object v) {
        String s = String.valueOf(v);
        return s.contains(" ") ? "\"" + s.replace("\"", "'") + "\"" : s;
    }
}
