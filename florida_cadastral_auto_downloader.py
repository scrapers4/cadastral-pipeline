#!/usr/bin/env python3
"""
Florida Cadastral Auto Downloader con Playwright
Obtiene automáticamente la URL del File Geodatabase y descarga con múltiples conexiones
"""

import os
import sys
import time
import asyncio
import requests
import threading
from pathlib import Path
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

# Instalación automática de dependencias
def install_dependencies():
    """Instala las dependencias necesarias si no están disponibles"""
    dependencies = {
        'playwright': 'playwright',
        'tqdm': 'tqdm',
        'requests': 'requests'
    }
    
    for package, import_name in dependencies.items():
        try:
            __import__(import_name)
        except ImportError:
            print(f"📦 Instalando {package}...")
            import subprocess
            subprocess.check_call([sys.executable, "-m", "pip", "install", package])
    
    # Instalar navegador de Playwright si es necesario
    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            if not p.chromium.launch():
                pass
    except:
        print("📦 Instalando navegador Chromium para Playwright...")
        import subprocess
        subprocess.check_call(["playwright", "install", "chromium"])

# Instalar dependencias antes de importar
install_dependencies()

from playwright.sync_api import sync_playwright
from tqdm import tqdm

class FloridaCadastralAutoDownloader:
    def __init__(self, output_dir="./downloads", num_threads=4):
        """
        Inicializa el descargador automático
        
        Args:
            output_dir: Directorio de salida
            num_threads: Número de conexiones paralelas
        """
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(exist_ok=True)
        self.num_threads = num_threads
        self.chunk_size = 1024 * 1024  # 1MB
        self.lock = threading.Lock()
        self.downloaded_bytes = 0
        self.geodata_url = "https://geodata.floridagio.gov/datasets/efa909d6b1c841d298b0a649e7f71cf2_0/explore?location=28.231820%2C-80.654664%2C14.59"
        
    def get_download_url_with_playwright(self):
        """
        Usa Playwright para obtener la URL de descarga del File Geodatabase
        """
        print("\n🌐 OBTENIENDO URL DE DESCARGA CON PLAYWRIGHT")
        print("-" * 60)
        print(f"📍 Navegando a: {self.geodata_url}")
        
        with sync_playwright() as p:
            # Lanzar navegador
            browser = p.chromium.launch(
                headless=True,  # True para no mostrar ventana
                args=['--disable-gpu', '--no-sandbox']
            )
            
            try:
                context = browser.new_context(
                    user_agent='Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
                )
                page = context.new_page()
                
                # Navegar a la página
                print("⏳ Cargando página...")
                page.goto(self.geodata_url, wait_until='networkidle', timeout=30000)
                
                # Esperar un poco para que cargue el contenido dinámico
                page.wait_for_timeout(3000)
                
                print("🔍 Buscando enlace del File Geodatabase...")
                
                # Estrategias para encontrar el enlace
                download_url = None
                
                # Estrategia 1: Buscar por texto específico
                try:
                    file_gdb_link = page.locator('text="File Geodatabase"').first
                    if file_gdb_link:
                        # Buscar el botón de descarga cercano
                        parent = file_gdb_link.locator('..')
                        download_button = parent.locator('calcite-button[href*=".zip"]').first
                        if download_button:
                            download_url = download_button.get_attribute('href')
                except:
                    pass
                
                # Estrategia 2: Buscar directamente el enlace al archivo ZIP
                if not download_url:
                    try:
                        # Buscar todos los enlaces que contengan Cadastral_Statewide.zip
                        links = page.locator('a[href*="Cadastral_Statewide.zip"], calcite-button[href*="Cadastral_Statewide.zip"]')
                        if links.count() > 0:
                            download_url = links.first.get_attribute('href')
                    except:
                        pass
                
                # Estrategia 3: Buscar en todo el HTML
                if not download_url:
                    try:
                        html_content = page.content()
                        import re
                        # Buscar URLs que terminen en Cadastral_Statewide.zip
                        pattern = r'https?://[^\s"\'<>]+Cadastral_Statewide\.zip'
                        matches = re.findall(pattern, html_content)
                        if matches:
                            download_url = matches[0]
                    except:
                        pass
                
                # Estrategia 4: Buscar el elemento específico que proporcionaste
                if not download_url:
                    try:
                        # Buscar el div con la clase download-option-card que contiene "File Geodatabase"
                        file_gdb_card = page.locator('.download-option-card:has-text("File Geodatabase")')
                        if file_gdb_card.count() > 0:
                            # Dentro de ese card, buscar el botón con href
                            button = file_gdb_card.locator('calcite-button[href]').first
                            if button:
                                download_url = button.get_attribute('href')
                    except:
                        pass
                
                if download_url:
                    print(f"✅ URL encontrada: {download_url}")
                    return download_url
                else:
                    print("❌ No se pudo encontrar la URL de descarga")
                    
                    # Tomar screenshot para debugging
                    screenshot_path = self.output_dir / "page_screenshot.png"
                    page.screenshot(path=str(screenshot_path))
                    print(f"📸 Screenshot guardado en: {screenshot_path}")
                    
                    # URL de respaldo conocida
                    backup_url = "https://publicfiles.dep.state.fl.us/otis/gis/data/Cadastral_Statewide.zip"
                    print(f"⚠️  Usando URL de respaldo: {backup_url}")
                    return backup_url
                    
            finally:
                browser.close()
    
    def download_chunk(self, url, start, end, chunk_id, pbar):
        """
        Descarga un chunk específico del archivo
        """
        headers = {'Range': f'bytes={start}-{end}'}
        temp_file = self.output_dir / f".cadastral_part{chunk_id}"
        
        try:
            session = requests.Session()
            adapter = requests.adapters.HTTPAdapter(max_retries=3)
            session.mount('http://', adapter)
            session.mount('https://', adapter)
            
            response = session.get(url, headers=headers, stream=True, timeout=30)
            response.raise_for_status()
            
            with open(temp_file, 'wb') as f:
                for chunk in response.iter_content(chunk_size=self.chunk_size):
                    if chunk:
                        f.write(chunk)
                        chunk_len = len(chunk)
                        with self.lock:
                            self.downloaded_bytes += chunk_len
                            pbar.update(chunk_len)
            
            return chunk_id, temp_file
            
        except Exception as e:
            print(f"\n⚠️  Error en chunk {chunk_id}: {e}")
            if temp_file.exists():
                temp_file.unlink()
            return chunk_id, None
    
    def merge_chunks(self, output_file, chunk_files):
        """
        Une todos los chunks en el archivo final
        """
        print("\n🔧 Uniendo archivos parciales...")
        
        with open(output_file, 'wb') as output:
            for _, temp_file in sorted(chunk_files.items()):
                if temp_file and temp_file.exists():
                    with open(temp_file, 'rb') as input_file:
                        output.write(input_file.read())
                    temp_file.unlink()
        
        print("✅ Archivos unidos correctamente")
    
    def parallel_download(self, url, filename="Cadastral_Statewide.zip"):
        """
        Descarga el archivo usando múltiples conexiones paralelas
        """
        filepath = self.output_dir / filename
        
        # Verificar si ya existe el archivo completo
        if filepath.exists():
            existing_size = filepath.stat().st_size / (1024**3)
            if existing_size > 7.5:  # Probablemente completo si > 7.5 GB
                print(f"\n✅ El archivo ya existe y parece completo: {existing_size:.2f} GB")
                return filepath
        
        print("\n🚀 INICIANDO DESCARGA PARALELA")
        print("-" * 60)
        
        # Obtener información del archivo
        try:
            response = requests.head(url, timeout=10)
            file_size = int(response.headers.get('content-length', 0))
            supports_range = response.headers.get('accept-ranges') == 'bytes'
        except:
            print("❌ No se pudo obtener información del archivo")
            return None
        
        if not supports_range:
            print("⚠️  El servidor no soporta descargas parciales")
            print("    Descargando con conexión única...")
            
            # Descarga simple con una conexión
            response = requests.get(url, stream=True, timeout=30)
            with open(filepath, 'wb') as f:
                with tqdm(total=file_size, unit='B', unit_scale=True, desc=filename) as pbar:
                    for chunk in response.iter_content(chunk_size=self.chunk_size):
                        if chunk:
                            f.write(chunk)
                            pbar.update(len(chunk))
            return filepath
        
        print(f"📦 Tamaño del archivo: {file_size / (1024**3):.2f} GB")
        print(f"🔌 Conexiones paralelas: {self.num_threads}")
        
        # Calcular chunks
        chunk_size = file_size // self.num_threads
        chunks = []
        
        for i in range(self.num_threads):
            start = i * chunk_size
            end = start + chunk_size - 1 if i < self.num_threads - 1 else file_size - 1
            chunks.append((start, end, i))
        
        # Limpiar archivos parciales anteriores
        for i in range(self.num_threads):
            temp_file = self.output_dir / f".cadastral_part{i}"
            if temp_file.exists():
                temp_file.unlink()
        
        chunk_files = {}
        start_time = time.time()
        
        # Descargar chunks en paralelo
        with tqdm(
            total=file_size,
            unit='B',
            unit_scale=True,
            unit_divisor=1024,
            desc="Descarga total",
            ncols=100
        ) as pbar:
            
            with ThreadPoolExecutor(max_workers=self.num_threads) as executor:
                futures = []
                
                for start, end, chunk_id in chunks:
                    future = executor.submit(self.download_chunk, url, start, end, chunk_id, pbar)
                    futures.append(future)
                
                for future in as_completed(futures):
                    try:
                        chunk_id, temp_file = future.result()
                        if temp_file:
                            chunk_files[chunk_id] = temp_file
                            tqdm.write(f"  ✅ Parte {chunk_id + 1}/{self.num_threads} completada")
                    except Exception as e:
                        tqdm.write(f"  ❌ Error: {e}")
        
        # Verificar que todos los chunks se descargaron
        if len(chunk_files) != self.num_threads:
            print(f"\n❌ Solo se descargaron {len(chunk_files)}/{self.num_threads} partes")
            return None
        
        # Unir chunks
        self.merge_chunks(filepath, chunk_files)
        
        # Estadísticas finales
        elapsed = time.time() - start_time
        final_size = filepath.stat().st_size
        
        print("\n" + "="*70)
        print("  ✅ ¡DESCARGA COMPLETADA!")
        print("="*70)
        print(f"📁 Archivo: {filepath.absolute()}")
        print(f"📦 Tamaño: {final_size / (1024**3):.2f} GB")
        print(f"⏱️  Tiempo: {elapsed/60:.1f} minutos")
        print(f"📊 Velocidad: {(final_size / elapsed / (1024*1024)):.1f} MB/s")
        
        return filepath
    
    def run(self):
        """
        Ejecuta el proceso completo
        """
        print("\n" + "="*70)
        print("  🗺️  FLORIDA CADASTRAL AUTO DOWNLOADER")
        print("="*70)
        print(f"  Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*70)
        
        # Paso 1: Obtener URL con Playwright
        download_url = self.get_download_url_with_playwright()
        
        if not download_url:
            print("\n❌ No se pudo obtener la URL de descarga")
            return False
        
        # Paso 2: Descargar con conexiones paralelas
        result = self.parallel_download(download_url)
        
        if result:
            # Verificar el archivo
            print("\n🔍 Verificando archivo...")
            try:
                import zipfile
                with zipfile.ZipFile(result, 'r') as zf:
                    test = zf.testzip()
                    if test is None:
                        print(f"✅ ZIP válido con {len(zf.namelist())} archivos")
                        return True
                    else:
                        print(f"❌ Archivo corrupto: {test}")
                        return False
            except Exception as e:
                print(f"❌ Error verificando: {e}")
                return False
        
        return False

def main():
    """Función principal"""
    print("\n🚀 INICIANDO DESCARGA AUTOMÁTICA DE FLORIDA CADASTRAL")
    
    # Preguntar número de conexiones
    try:
        num_threads = input("\n🔌 Número de conexiones paralelas (1-8) [4]: ").strip()
        num_threads = int(num_threads) if num_threads else 4
        num_threads = max(1, min(8, num_threads))
    except:
        num_threads = 4
    
    print(f"✅ Usando {num_threads} conexiones paralelas")
    
    # Crear y ejecutar el descargador
    downloader = FloridaCadastralAutoDownloader(num_threads=num_threads)
    
    try:
        success = downloader.run()
        
        if success:
            print("\n💡 Próximos pasos:")
            print("   1. Descomprime: unzip downloads/Cadastral_Statewide.zip")
            print("   2. Procesa los datos según necesites")
        else:
            print("\n❌ La descarga no se completó correctamente")
            
    except KeyboardInterrupt:
        print("\n\n⏸️  Descarga cancelada por el usuario")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()