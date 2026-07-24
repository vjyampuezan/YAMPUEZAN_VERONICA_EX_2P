package com.espe.meditrack.service;

import com.espe.meditrack.model.Appointment;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.util.Arrays;
import java.util.List;

@Service
public class AppointmentService {

    public Flux<Appointment> getValidAppointments() {
        List<Appointment> lista = Arrays.asList(
                new Appointment("A1", "Carlos", "Cardiología", 50.0, Arrays.asList("doc1@test.com")),
                new Appointment("A2", "Maria", "Pediatría", 30.0, Arrays.asList("doc2@test.com")),
                new Appointment("A3", "Jose", "Dermatología", 40.0, Arrays.asList("doc3@test.com")),
                new Appointment("I1", "Invalido1", "General", 0.0, Arrays.asList("error@test.com")), // Costo 0
                new Appointment("I2", "Invalido2", "General", 10.0, List.of()) // Email vacío
        );

        return Flux.fromIterable(lista)
                // filter: Descarta citas con costo <= 0 o lista de correos vacía (Regla de negocio)
                .filter(a -> a.getCostUsd() > 0 && !a.getNotifyEmails().isEmpty())
                // map: Transformamos la especialidad a MAYÚSCULAS para cumplir el requerimiento de transformación
                .map(a -> new Appointment(a.getId(), a.getPatientName(), a.getSpecialty().toUpperCase(), a.getCostUsd(), a.getNotifyEmails()))
                // defaultIfEmpty: Si después del filtro no queda nada, emite una cita genérica
                .defaultIfEmpty(new Appointment("0", "GENÉRICO", "GENERAL", 1.0, Arrays.asList("admin@espe.edu.ec")));
    }

    public Mono<Appointment> findById(String id) {
        return getValidAppointments()
                .filter(a -> a.getId().equals(id))
                .next() // Toma el primero que coincida
                // switchIfEmpty: Lanza un error si no se encuentra el ID de forma reactiva
                .switchIfEmpty(Mono.error(new RuntimeException("Cita no encontrada")));
    }
}
}