package main

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// ==========================================
// 1. INTERFACES Y MANEJO DE ERRORES
// ==========================================

// Transmisible define el contrato polimórfico para cualquier contenido multimedia.
// En Go, cualquier estructura que implemente estos métodos cumplirá la interfaz automáticamente.
type Transmisible interface {
	ObtenerInfoEmision() string
	// GenerarSiguienteChunk ahora incluye manejo de errores. Si el stream se corta
	// o el archivo se corrompe, devolverá un error descriptivo.
	GenerarSiguienteChunk(secuencia int) ([]byte, error)
}

// Errores comunes del sistema de streaming definidos explícitamente
var (
	ErrArchivoCorrupto = errors.New("error crítico: el fragmento del archivo de video está corrupto")
	ErrSenalPerdida    = errors.New("error de red: se perdió la señal de ingesta del streaming en vivo")
)

// ==========================================
// 2. ENCAPSULACIÓN Y COMPOSICIÓN (POO)
// ==========================================

// RecursoMultimedia actúa como estructura base.
// Nota: En un entorno real con múltiples paquetes, los campos en minúscula
// quedarían completamente privados (encapsulados) dentro de su paquete.
type RecursoMultimedia struct {
	id          string // Encapsulado: identificador único
	titulo      string // Encapsulado: nombre del contenido
	duracionSeg int    // Encapsulado: tiempo total en segundos
	bitrateKbps int    // Encapsulado: tasa de bits (calidad)
}

// VideoVOD representa contenido pregrabado (Video on Demand) y compone a RecursoMultimedia.
type VideoVOD struct {
	RecursoMultimedia        // Composición por Embedding (Herencia de alcance en Go)
	codec             string // Encapsulado: formato de compresión (ej. H.264)
	tamanoTotalMB     float64
}

// NuevoVideoVOD es un constructor funcional que asegura la correcta inicialización del objeto encapsulado.
func NuevoVideoVOD(id, titulo string, duracion, bitrate int, codec string, tamano float64) VideoVOD {
	return VideoVOD{
		RecursoMultimedia: RecursoMultimedia{id: id, titulo: titulo, duracionSeg: duracion, bitrateKbps: bitrate},
		codec:             codec,
		tamanoTotalMB:     tamano,
	}
}

// StreamingEnVivo representa transmisiones en tiempo real.
type StreamingEnVivo struct {
	RecursoMultimedia
	plataformaIngesta string // Encapsulado: protocolo origen (ej. RTMP)
	espectadores      int
}

// NuevoStreamingEnVivo es el constructor funcional para transmisiones en tiempo real.
func NuevoStreamingEnVivo(id, titulo string, bitrate int, plataforma string, espectadores int) StreamingEnVivo {
	return StreamingEnVivo{
		RecursoMultimedia: RecursoMultimedia{id: id, titulo: titulo, duracionSeg: 0, bitrateKbps: bitrate},
		plataformaIngesta: plataforma,
		espectadores:      espectadores,
	}
}

// ==========================================
// 3. IMPLEMENTACIÓN DE MÉTODOS Y POLIMORFISMO
// ==========================================

// ObtenerInfoEmision es un método de la estructura base heredado por los hijos.
func (rm RecursoMultimedia) ObtenerInfoEmision() string {
	return fmt.Sprintf("[%s] -> Título: %s | Calidad de Red: %d Kbps", rm.id, rm.titulo, rm.bitrateKbps)
}

// GenerarSiguienteChunk para VideoVOD (Implementa la interfaz Transmisible)
func (v VideoVOD) GenerarSiguienteChunk(secuencia int) ([]byte, error) {
	// Simulación de control de errores: Si el cliente pide un fragmento negativo, lanzamos un fallo.
	// También simulamos una probabilidad del 5% de que el almacenamiento falle.
	if rand.Float32() < 0.05 {
		return nil, ErrArchivoCorrupto
	}

	dataFake := fmt.Sprintf("CHUNK-VOD-#%d-[Video:%s-Codec:%s]", secuencia, v.titulo, v.codec)
	return []byte(dataFake), nil
}

// GenerarSiguienteChunk para StreamingEnVivo (Implementa la interfaz Transmisible)
func (e StreamingEnVivo) GenerarSiguienteChunk(secuencia int) ([]byte, error) {
	// Simulación de control de errores de red: Las transmisiones en vivo sufren caídas.
	// Simulamos un 10% de probabilidad de pérdida de señal de ingesta de la cámara.
	if rand.Float32() < 0.10 {
		return nil, ErrSenalPerdida
	}

	jitter := rand.Intn(50) // Fluctuación de milisegundos
	dataFake := fmt.Sprintf("CHUNK-LIVE-#%d-[CamaraEnVivo-Latencia:%dms-Viewers:%d]", secuencia, jitter, e.espectadores)
	return []byte(dataFake), nil
}

// ==========================================
// 4. MOTOR CONCURRENTE CON BUFFERING Y CANALES
// ==========================================

type ServidorStreaming struct {
	AnchoBandaDisponible float64
}

// TransmitirContenido es la funcionalidad más compleja del sistema.
// Orquesta la lectura asíncrona de datos, el almacenamiento en buffer (canales) y el envío seguro.
func (ss *ServidorStreaming) TransmitirContenido(usuarioID string, contenido Transmisible, chunksATransmitir int, wg *sync.WaitGroup) {
	// DEFER asegura que el contador del WaitGroup se reduzca al terminar la función,
	// evitando que el hilo principal (main) se quede esperando infinitamente si hay un pánico.
	defer wg.Done()

	// EXPLICACIÓN COMPLEJA - BUFFERED CHANNEL:
	// Creamos un canal con un buffer de tamaño 2. Esto actúa exactamente como el "Buffer" de YouTube o Netflix.
	// Permite que el hilo que procesa el video trabaje por adelantado sin bloquearse,
	// almacenando hasta 2 fragmentos en la memoria RAM mientras el reproductor del cliente los va consumiendo.
	canalBuffer := make(chan []byte, 2)

	// Canal auxiliar para comunicar errores graves ocurridos dentro de las subrutinas (Goroutines).
	canalError := make(chan error, 1)

	fmt.Printf("[SERVER] Pipeline de red inicializado para Cliente: %s\n", usuarioID)

	// GOROUTINE PRODUCTORA (Subproceso asíncrono en segundo plano)
	// Se encarga de "fabricar" o leer los fragmentos de video y meterlos al canal.
	go func() {
		// Aseguramos el cierre de los canales al finalizar este subproceso
		defer close(canalBuffer)
		defer close(canalError)

		for i := 1; i <= chunksATransmitir; i++ {
			// Invocación polimórfica: Go decidirá en tiempo de ejecución si llama a VideoVOD o StreamingEnVivo
			chunk, err := contenido.GenerarSiguienteChunk(i)

			// MANEJO DE ERRORES EN CONCURRENCIA:
			// Si la infraestructura de transmisión falla, capturamos el error,
			// lo enviamos al canal de errores para avisar al hilo supervisor y abortamos el bucle.
			if err != nil {
				canalError <- err
				return
			}

			// Introducción de datos al buffer de red
			canalBuffer <- chunk

			// Simula el tiempo físico que le toma a la CPU codificar el chunk de video
			time.Sleep(100 * time.Millisecond)
		}
	}()

	// HILO CONSUMIDOR Y SUPERVISOR (Ejecutándose en la Goroutine actual)
	// Implementa un bucle infinito controlado para consumir el video o reaccionar a errores en tiempo real.
	for {
		select {
		case err, ok := <-canalError:
			// Si el canal de error tiene un dato, procesamos el fallo de infraestructura inmediatamente.
			if ok && err != nil {
				fmt.Printf("[ALERTA CRÍTICA - CLIENTE %s] Transmisión interrumpida debido a: %s\n", usuarioID, err)
				return // Abortamos la conexión del cliente de forma segura
			}

		case chunk, abierto := <-canalBuffer:
			// Si el canal de video se cerró limpiamente y no quedan más chunks, la transmisión finalizó con éxito.
			if !abierto {
				fmt.Printf("[✓] Fin de la transmisión para Cliente: %s. Conexión cerrada limpiamente.\n", usuarioID)
				return
			}

			// Simulación del renderizado en la pantalla del usuario
			fmt.Printf("--> [Reproductor Cliente %s] Mostrando: %s\n", usuarioID, string(chunk))
			time.Sleep(150 * time.Millisecond) // Simula la tasa de refresco o reproducción del dispositivo
		}
	}
}

// ==========================================
// 5. FUNCIÓN PRINCIPAL (Escenario de Pruebas)
// ==========================================

func main() {
	// Inicializamos la semilla aleatoria para que las simulaciones de errores varíen en cada ejecución
	rand.Seed(time.Now().UnixNano())

	fmt.Println("=== BIOBOOKENGINE: MÓDULO 2 - STREAMING AVANZADO ===")
	fmt.Println("-----------------------------------------------------")

	// 1. Instanciación usando los constructores seguros (Encapsulamiento garantizado)
	pelicula := NuevoVideoVOD("VOD-77", "Sistemas Distribuidos", 120, 4500, "HEVC/H.265", 1200.5)
	claseVivo := NuevoStreamingEnVivo("LIVE-99", "Streaming en Vivo: Final de Programación", 3000, "RTMP Ingest", 250)

	servidor := ServidorStreaming{AnchoBandaDisponible: 1000.0}
	var wg sync.WaitGroup

	fmt.Println(">>> Iniciando transmisiones simultáneas concurrentes...")
	fmt.Println("[INFO]", pelicula.ObtenerInfoEmision())
	fmt.Println("[INFO]", claseVivo.ObtenerInfoEmision())
	fmt.Println("-----------------------------------------------------")

	// 2. Lanzamos hilos de transmisión paralelos utilizando Goroutines
	wg.Add(2)
	go servidor.TransmitirContenido("User-Carlos-VOD", pelicula, 5, &wg)
	go servidor.TransmitirContenido("User-Maria-LIVE", claseVivo, 5, &wg)

	// El hilo principal se bloquea aquí hasta que ambos subprocesos terminen o aborten por error
	wg.Wait()

	fmt.Println("-----------------------------------------------------")
	fmt.Println("Monitoreo terminado. Servidor en espera de nuevas conexiones.")
}
