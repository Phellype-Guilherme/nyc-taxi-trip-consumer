package com.nyctaxi.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Component
public class TripFilter {

    @Value("${app.filter.date-start}")
    private String dateStartStr;
    @Value("${app.filter.date-end}")
    private String dateEndStr;
    @Value("${app.filter.bbox}")
    private String bboxStr;

    private LocalDate dateStart, dateEnd;
    private double lonMin, latMin, lonMax, latMax;

    private static final DateTimeFormatter[] FMTS = {
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"),
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'"),
            DateTimeFormatter.ISO_LOCAL_DATE_TIME
    };

    @PostConstruct
    void init() {
        dateStart = LocalDate.parse(dateStartStr);
        dateEnd = LocalDate.parse(dateEndStr);
        String[] p = bboxStr.split(",");
        lonMin = Double.parseDouble(p[0].trim());
        latMin = Double.parseDouble(p[1].trim());
        lonMax = Double.parseDouble(p[2].trim());
        latMax = Double.parseDouble(p[3].trim());
    }

    @Value("${app.filter.date-start}") LocalDate start;
    @Value("${app.filter.date-end}") LocalDate end;
    @Value("${app.filter.bbox}") String bbox; // minLon,minLat,maxLon,maxLat

    public boolean accept(LocalDate date, double lon, double lat) {
        if (date.isBefore(start) || date.isAfter(end)) return false;
        String[] b = bbox.split(",");
        double minLon = Double.parseDouble(b[0]), minLat = Double.parseDouble(b[1]);
        double maxLon = Double.parseDouble(b[2]), maxLat = Double.parseDouble(b[3]);
        return lon >= minLon && lon <= maxLon && lat >= minLat && lat <= maxLat;
    }

    /**
     * True = manter; False = descartar (lixo óbvio)
     */
    public boolean accept(JsonNode r) {
        // 1. Campos essenciais existem?
        if (!r.hasNonNull("pickup_datetime")
                || !r.hasNonNull("pickup_lon") || !r.hasNonNull("pickup_lat")) return false;

        // 2. Coordenadas zeradas (sentinela clássica do dataset)
        double plon = r.get("pickup_lon").asDouble();
        double plat = r.get("pickup_lat").asDouble();
        if (plon == 0.0 && plat == 0.0) return false;

        // 3. Bbox NYC
        if (plon < lonMin || plon > lonMax || plat < latMin || plat > latMax) return false;

        // 4. Janela de datas
        LocalDateTime dt = parseDate(r.get("pickup_datetime").asText());
        if (dt == null) return false;
        LocalDate d = dt.toLocalDate();
        if (d.isBefore(dateStart) || d.isAfter(dateEnd)) return false;

        return true;
    }

    private LocalDateTime parseDate(String s) {
        if (s == null || s.isBlank()) return null;
        String clean = s.replace(" UTC", "").trim();
        for (DateTimeFormatter f : FMTS) {
            try {
                return LocalDateTime.parse(clean, f);
            } catch (Exception ignored) {
            }
        }
        return null;
    }
}
