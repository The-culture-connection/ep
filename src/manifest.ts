import { StorageService } from './storage.js';
import { ZipIngestionResult } from './zipIngestor.js';
import { HtmlIngestionResult } from './htmlIngestor.js';

export interface ManifestFile {
  filename: string;
  dojUrl: string;
  storagePath: string;
  sha256?: string;
  sizeBytes?: number;
}

export interface Manifest {
  datasetNumber: number;
  sourceType: 'zip' | 'html';
  ingestionRunId: string;
  ingestedAt: string;
  files: ManifestFile[];
}

export class ManifestService {
  private storage: StorageService;

  constructor(storage: StorageService) {
    this.storage = storage;
  }

  async createManifestFromZipResult(
    result: ZipIngestionResult,
    runId: string,
    zipUrl: string
  ): Promise<Manifest> {
    const files: ManifestFile[] = result.files
      .filter(f => f.status === 'uploaded')
      .map(f => ({
        filename: f.filename,
        dojUrl: zipUrl,
        storagePath: f.storagePath || '',
        sizeBytes: undefined, // Will be populated from Firestore if needed
      }));

    const manifest: Manifest = {
      datasetNumber: result.dataset,
      sourceType: 'zip',
      ingestionRunId: runId,
      ingestedAt: new Date().toISOString(),
      files,
    };

    return manifest;
  }

  async createManifestFromHtmlResult(
    result: HtmlIngestionResult,
    runId: string
  ): Promise<Manifest> {
    const files: ManifestFile[] = result.files
      .filter(f => f.status === 'uploaded')
      .map(f => ({
        filename: f.filename,
        dojUrl: f.dojUrl,
        storagePath: f.storagePath || '',
        sizeBytes: undefined,
      }));

    const manifest: Manifest = {
      datasetNumber: result.dataset,
      sourceType: 'html',
      ingestionRunId: runId,
      ingestedAt: new Date().toISOString(),
      files,
    };

    return manifest;
  }

  async uploadManifest(manifest: Manifest): Promise<void> {
    const storagePath = `epstein/manifests/doj_disclosures/dataset_${manifest.datasetNumber}/manifest.json`;
    const jsonContent = JSON.stringify(manifest, null, 2);
    const { Readable } = await import('stream');
    const stream = Readable.from([jsonContent]);

    await this.storage.uploadStream(stream, storagePath, 'application/json');
    console.log(`[Manifest] Uploaded manifest for dataset ${manifest.datasetNumber} to ${storagePath}`);
  }
}
