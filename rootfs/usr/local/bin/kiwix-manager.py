#!/usr/bin/env python3
"""Kiwix ZIM management API. Safe, resumable downloads and simple web UI."""
import argparse
import asyncio
import errno
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse, unquote
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

import aiofiles
from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import HTMLResponse
import uvicorn

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s', stream=sys.stdout)
logger = logging.getLogger('kiwix-manager')
app = FastAPI(title='Kiwix Management API')
storage_path = None
max_upload_size = 10000 * 1024 * 1024
jobs = {}
active_files = set()
state_lock = threading.RLock()
MIN_FREE = 10 * 1024**3
CHUNK = 1024 * 1024
RETRIES = 8


def size_fmt(n):
    n = float(n)
    for unit in ('B', 'KiB', 'MiB', 'GiB', 'TiB'):
        if abs(n) < 1024:
            return f'{n:.1f} {unit}'
        n /= 1024
    return f'{n:.1f} PiB'


def free_bytes():
    return shutil.disk_usage(storage_path).free


def ensure_space(n=0):
    free = free_bytes()
    if free - n < MIN_FREE:
        raise SpaceError(f'Low disk space: {size_fmt(free)} free; reserving {size_fmt(MIN_FREE)}. Partial file retained.')


class SpaceError(Exception):
    pass


class DownloadError(Exception):
    pass


def validate_name(name):
    if not name or name in ('.', '..') or '/' in name or '\\' in name or '\x00' in name or Path(name).name != name:
        raise HTTPException(400, 'Invalid filename')
    return name


def file_info(path):
    st = path.stat()
    return {'name': path.name, 'size': st.st_size, 'size_formatted': size_fmt(st.st_size),
            'modified': datetime.fromtimestamp(st.st_mtime).isoformat()}


def library_add(path):
    try:
        result = subprocess.run(['kiwix-manage', str(storage_path / 'library.xml'), 'add', str(path)],
                                capture_output=True, text=True, timeout=90)
        if result.returncode:
            logger.warning('Library add failed for %s: %s', path.name, result.stderr.strip())
            return False
        return True
    except Exception as exc:
        logger.warning('Library add failed for %s: %s', path.name, exc)
        return False


def library_remove(path):
    library = storage_path / 'library.xml'
    if not library.exists():
        return
    try:
        result = subprocess.run(['kiwix-manage', str(library), 'remove', str(path)],
                                capture_output=True, text=True, timeout=30)
        if result.returncode:
            logger.warning('Library removal warning: %s', result.stderr.strip())
    except Exception as exc:
        logger.warning('Library removal warning: %s', exc)


def update_job(job, **changes):
    with state_lock:
        job.update(changes)
        total = job.get('total_size', 0)
        if total:
            job['progress'] = min(100, int(job.get('downloaded', 0) * 100 / total))


def metadata_path(part):
    return part.with_name(part.name + '.json')


def load_meta(part):
    try:
        return json.loads(metadata_path(part).read_text())
    except (OSError, ValueError):
        return {}


def save_meta(part, url, etag, modified, total):
    meta = metadata_path(part)
    tmp = meta.with_name(meta.name + '.tmp')
    tmp.write_text(json.dumps({'url': url, 'etag': etag, 'last_modified': modified, 'total': total}))
    os.replace(tmp, meta)


def parse_total(headers, status, offset):
    length = headers.get('Content-Length')
    if status == 206:
        match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)', headers.get('Content-Range', ''))
        if not match:
            raise DownloadError('Missing or invalid Content-Range')
        start, end, total = map(int, match.groups())
        if start != offset or end < start or end >= total:
            raise DownloadError('Unexpected resume range')
        if length is not None and int(length) != end - start + 1:
            raise DownloadError('Inconsistent response length')
        return total
    if status == 200:
        if length is None or not length.isdigit() or int(length) <= 0:
            raise DownloadError('Server did not provide a valid Content-Length')
        return int(length)
    raise DownloadError(f'Unexpected HTTP status {status}')


def download_worker(url, destination, job):
    part = destination.with_name(destination.name + '.part')
    try:
        update_job(job, status='downloading')
        for attempt in range(RETRIES):
            offset = part.stat().st_size if part.exists() else 0
            meta = load_meta(part)
            if offset and meta.get('url') and meta['url'] != url:
                raise DownloadError('Partial file belongs to a different URL. Delete it before restarting.')
            if offset and not meta:
                raise DownloadError('Partial file lacks resume metadata. Delete it before restarting safely.')
            if offset and meta.get('total') and offset > meta['total']:
                raise DownloadError('Partial file exceeds expected size')
            headers = {'User-Agent': 'Kiwix-HA-Downloader/3.0', 'Accept-Encoding': 'identity'}
            if offset:
                headers['Range'] = f'bytes={offset}-'
                validator = meta.get('etag') or meta.get('last_modified')
                if validator:
                    headers['If-Range'] = validator
            try:
                with urlopen(Request(url, headers=headers), timeout=90) as response:
                    status = response.status
                    total = parse_total(response.headers, status, offset)
                    etag = response.headers.get('ETag')
                    modified = response.headers.get('Last-Modified')
                    if status == 206:
                        if meta.get('total') and total != meta['total']:
                            raise DownloadError('Remote file size changed; partial file retained')
                        if meta.get('etag') and etag and meta['etag'] != etag:
                            raise DownloadError('Remote ETag changed; partial file retained')
                        mode = 'ab'
                    else:
                        # A 200 response to Range is a full restart, never append.
                        mode = 'wb'
                        offset = 0
                    if total <= 0:
                        raise DownloadError('Invalid remote file size')
                    # Preflight: check remaining expected bytes plus reserved free space.
                    ensure_space(total - offset)
                    save_meta(part, url, etag, modified, total)
                    update_job(job, total_size=total, downloaded=offset)
                    logger.info('Downloading %s attempt %s: %s / %s', destination.name, attempt + 1,
                                size_fmt(offset), size_fmt(total))
                    downloaded = offset
                    with open(part, mode) as output:
                        while True:
                            chunk = response.read(CHUNK)
                            if not chunk:
                                break
                            if downloaded + len(chunk) > total:
                                raise DownloadError('Server sent more data than advertised')
                            ensure_space(len(chunk))
                            output.write(chunk)
                            downloaded += len(chunk)
                            update_job(job, downloaded=downloaded)
                    if downloaded != total or part.stat().st_size != total:
                        raise OSError(f'Incomplete response: {downloaded}/{total} bytes')
                    os.replace(part, destination)
                    metadata_path(part).unlink(missing_ok=True)
                    registered = library_add(destination)
                    update_job(job, status='completed', downloaded=total, progress=100,
                               library_registered=registered)
                    logger.info('Completed %s (%s)', destination.name, size_fmt(total))
                    return
            except HTTPError as exc:
                if exc.code == 416:
                    # Never assume an existing partial file is complete solely from 416.
                    remote = re.fullmatch(r'bytes \*/(\d+)', exc.headers.get('Content-Range', ''))
                    if remote and meta.get('total') == int(remote.group(1)) == offset and offset > 0:
                        os.replace(part, destination)
                        metadata_path(part).unlink(missing_ok=True)
                        registered = library_add(destination)
                        update_job(job, status='completed', downloaded=offset, total_size=offset,
                                   progress=100, library_registered=registered)
                        return
                    raise DownloadError('Server rejected resume range; partial file retained') from exc
                if exc.code not in (408, 429, 500, 502, 503, 504):
                    raise DownloadError(f'HTTP {exc.code}: {exc.reason}') from exc
                logger.warning('Transient HTTP error: %s', exc)
            except (URLError, TimeoutError, ConnectionError, OSError) as exc:
                if isinstance(exc, OSError) and getattr(exc, 'errno', None) == errno.ENOSPC:
                    raise SpaceError('Filesystem is full; partial file retained') from exc
                logger.warning('Retryable download error: %s', exc)
            if attempt + 1 < RETRIES:
                time.sleep(min(5 * (attempt + 1), 30))
        raise DownloadError('Download interrupted after retries; partial file retained')
    except Exception as exc:
        logger.error('Download failed for %s: %s', destination.name, exc)
        update_job(job, status='failed', error=str(exc))
    finally:
        with state_lock:
            active_files.discard(destination.name)


@app.get('/', response_class=HTMLResponse)
async def management_ui():
    return HTMLResponse(UI)


@app.get('/api/storage')
async def storage_info():
    usage = shutil.disk_usage(storage_path)
    return {'total': usage.total, 'used': usage.used, 'free': usage.free,
            'free_formatted': size_fmt(usage.free), 'reserve_formatted': size_fmt(MIN_FREE)}


@app.get('/api/zim')
async def list_zim_files():
    return sorted([file_info(p) for p in storage_path.glob('*.zim') if p.is_file()],
                  key=lambda x: x['modified'], reverse=True)


@app.get('/api/partials')
async def list_partials():
    result = []
    for part in storage_path.glob('*.zim.part'):
        if part.is_file():
            info = file_info(part)
            info['filename'] = part.name[:-5]
            info['expected_size'] = load_meta(part).get('total')
            with state_lock:
                info['active'] = info['filename'] in active_files
            result.append(info)
    return sorted(result, key=lambda x: x['modified'], reverse=True)


@app.post('/api/zim/download')
async def start_download(data: dict):
    url = (data.get('url') or '').strip()
    parsed = urlparse(url)
    if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password:
        raise HTTPException(400, 'A valid HTTP(S) URL is required')
    filename = validate_name(unquote(Path(parsed.path).name))
    if not filename.lower().endswith('.zim'):
        raise HTTPException(400, 'URL must point to a .zim file')
    destination = storage_path / filename
    with state_lock:
        if destination.exists():
            raise HTTPException(409, 'Completed file already exists')
        if filename in active_files:
            raise HTTPException(409, 'A download or upload for this filename is already running')
        active_files.add(filename)
        job_id = uuid.uuid4().hex
        job = {'job_id': job_id, 'filename': filename, 'status': 'pending',
               'progress': 0, 'downloaded': 0, 'total_size': 0, 'error': None,
               'started_at': datetime.now().isoformat()}
        jobs[job_id] = job
    try:
        threading.Thread(target=download_worker, args=(url, destination, job), daemon=True).start()
    except Exception:
        with state_lock:
            active_files.discard(filename)
            jobs.pop(job_id, None)
        raise
    return {'job_id': job_id, 'filename': filename, 'status': 'started'}


@app.get('/api/download/{job_id}/status')
async def download_status(job_id: str):
    with state_lock:
        if job_id not in jobs:
            raise HTTPException(404, 'Download job not found (jobs reset when add-on restarts)')
        return dict(jobs[job_id])


@app.get('/api/downloads')
async def all_downloads():
    with state_lock:
        return list(jobs.values())


@app.delete('/api/partials/{filename}')
async def delete_partial(filename: str):
    validate_name(filename)
    if not filename.endswith('.zim'):
        raise HTTPException(400, 'Expected a .zim filename')
    with state_lock:
        if filename in active_files:
            raise HTTPException(409, 'Download is active; wait until it stops before deleting')
        part = storage_path / (filename + '.part')
        if not part.is_file():
            raise HTTPException(404, 'Partial file not found')
        part.unlink()
        metadata_path(part).unlink(missing_ok=True)
    return {'message': f'Deleted incomplete download {filename}'}


@app.post('/api/zim/upload')
async def upload_zim_file(file: UploadFile = File(...)):
    filename = validate_name(file.filename or '')
    if not filename.lower().endswith('.zim'):
        raise HTTPException(400, 'File must have .zim extension')
    dest = storage_path / filename
    temp = storage_path / (filename + '.upload')
    with state_lock:
        if filename in active_files or dest.exists() or temp.exists():
            raise HTTPException(409, 'File already exists or is being transferred')
        active_files.add(filename)
    try:
        count = 0
        async with aiofiles.open(temp, 'xb') as output:
            while True:
                chunk = await file.read(CHUNK)
                if not chunk:
                    break
                count += len(chunk)
                if count > max_upload_size:
                    raise HTTPException(413, f'Upload exceeds {size_fmt(max_upload_size)}')
                ensure_space(len(chunk))
                await output.write(chunk)
        if count == 0:
            raise HTTPException(400, 'Empty file')
        os.replace(temp, dest)
        registered = await asyncio.to_thread(library_add, dest)
        return {'filename': filename, 'size': count, 'size_formatted': size_fmt(count),
                'library_registered': registered}
    except SpaceError as exc:
        raise HTTPException(507, str(exc)) from exc
    finally:
        temp.unlink(missing_ok=True)
        await file.close()
        with state_lock:
            active_files.discard(filename)


@app.delete('/api/zim/{filename}')
async def delete_zim_file(filename: str):
    validate_name(filename)
    if not filename.endswith('.zim'):
        raise HTTPException(400, 'Expected a .zim filename')
    with state_lock:
        if filename in active_files:
            raise HTTPException(409, 'File is currently being transferred')
        path = storage_path / filename
        if not path.is_file():
            raise HTTPException(404, 'File not found')
        active_files.add(filename)
    try:
        await asyncio.to_thread(library_remove, path)
        path.unlink()
        return {'message': f'Deleted {filename}'}
    finally:
        with state_lock:
            active_files.discard(filename)


@app.get('/api/zim/{filename}/info')
async def zim_info(filename: str):
    validate_name(filename)
    path = storage_path / filename
    if not path.is_file() or not filename.endswith('.zim'):
        raise HTTPException(404, 'File not found')
    return file_info(path)


def scan_library():
    library = storage_path / 'library.xml'
    known = set()
    if library.exists():
        try:
            import xml.etree.ElementTree as ET
            root = ET.parse(library).getroot()
            known = {Path(book.get('path', '')).name for book in root.iter('book')}
        except Exception as exc:
            logger.warning('Cannot parse library.xml: %s', exc)
    for path in storage_path.glob('*.zim'):
        if path.is_file() and path.name not in known:
            library_add(path)


UI = r'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Kiwix ZIM File Manager</title>
<style>
body{font:15px system-ui,Arial,sans-serif;background:#f2f5f8;color:#263238;margin:0;padding:22px}
main{max-width:1000px;margin:auto;background:white;padding:26px;border-radius:12px;box-shadow:0 3px 14px #0001}
h1{color:#234b67}section{border-top:1px solid #ddd;padding:20px 0}input{padding:11px;width:min(100%,680px);box-sizing:border-box}
button{background:#1674aa;color:white;border:0;border-radius:5px;padding:10px 15px;cursor:pointer;margin:4px}
button.danger{background:#b52b37}button:disabled{opacity:.5;cursor:default}
.row{display:flex;justify-content:space-between;align-items:center;gap:10px;border:1px solid #ddd;padding:12px;margin:8px 0;border-radius:6px;overflow-wrap:anywhere}
small{color:#5e6d78}.bar{background:#dce6ed;border-radius:6px;height:22px;overflow:hidden;margin:10px 0}
.fill{background:#2388b9;color:white;height:100%;text-align:center;min-width:0;white-space:nowrap}
#message{white-space:pre-wrap;overflow-wrap:anywhere} .error{color:#b52b37}.ok{color:#137544}
</style></head><body><main><h1>📚 Kiwix ZIM File Manager</h1>
<p id="disk">Checking disk space...</p><p id="message" role="status"></p>
<section><h2>Download ZIM from URL</h2><form id="downloadForm">
<input id="url" type="url" placeholder="https://download.kiwix.org/zim/.../file.zim" required>
<button type="submit">Download / Resume</button></form>
<div id="jobs"></div></section>
<section><h2>Incomplete downloads</h2><p><small>Partial files use disk space even when they are not listed as ZIMs. Resuming requires the same URL.</small></p><div id="partials"></div></section>
<section><h2>Upload ZIM</h2><form id="uploadForm"><input id="uploadFile" type="file" accept=".zim" required><button type="submit">Upload</button></form>
<div class="bar" id="uploadBar" hidden><div class="fill" id="uploadFill"></div></div></section>
<section><h2>ZIM Files</h2><div id="files"></div></section>
</main><script>
// Use relative paths so both direct access and Home Assistant ingress can work.
const api = path => new URL('api/'+path, window.location.href.endsWith('/') ? window.location.href : window.location.href+'/').toString();
const $ = id => document.getElementById(id);
function message(text, bad=false){$('message').textContent=text;$('message').className=bad?'error':'ok'}
function el(tag,text){const x=document.createElement(tag);x.textContent=text;return x}
function row(label,details,buttonText,action,disabled=false){
 const r=el('div','');r.className='row';const info=el('div','');info.append(el('strong',label),el('br',''),el('small',details));r.append(info);
 if(buttonText){const b=el('button',buttonText);b.className='danger';b.disabled=disabled;b.onclick=action;r.append(b)}return r;
}
async function request(path,options){const r=await fetch(api(path),options);let data;try{data=await r.json()}catch{throw Error('Unexpected server response '+r.status)}if(!r.ok)throw Error(data.detail||r.statusText);return data}
async function refresh(){
 try{
 const [disk,files,partials,jobs]=await Promise.all([request('storage'),request('zim'),request('partials'),request('downloads')]);
 $('disk').textContent=`Free disk space: ${disk.free_formatted} (reserved minimum: ${disk.reserve_formatted})`;
 const f=$('files');f.replaceChildren();if(!files.length)f.append(el('p','No completed ZIM files found.'));
 for(const item of files)f.append(row(item.name,`${item.size_formatted} | ${item.modified}`,'Delete',async()=>{
 if(!confirm('Delete '+item.name+'?'))return;
 try{await request('zim/'+encodeURIComponent(item.name),{method:'DELETE'});message('Deleted '+item.name);refresh()}catch(e){message(e.message,true)}
 }));
 const p=$('partials');p.replaceChildren();if(!partials.length)p.append(el('p','No incomplete downloads.'));
 for(const item of partials)p.append(row(item.filename,`${item.size_formatted} downloaded${item.expected_size?' of '+(item.expected_size/1073741824).toFixed(1)+' GiB':''}${item.active?' | ACTIVE':''}`,'Delete partial',async()=>{
 if(!confirm('Permanently delete partial download '+item.filename+'?'))return;
 try{await request('partials/'+encodeURIComponent(item.filename),{method:'DELETE'});message('Partial deleted');refresh()}catch(e){message(e.message,true)}
 },item.active));
 const j=$('jobs');j.replaceChildren();for(const job of jobs.slice(-10).reverse()){
 const r=row(job.filename,`${job.status} | ${job.progress}% | ${(job.downloaded/1073741824).toFixed(2)} GiB / ${job.total_size?(job.total_size/1073741824).toFixed(2)+' GiB':'unknown'}${job.error?' | '+job.error:''}`);
 const bar=el('div','');bar.className='bar';const fill=el('div',job.progress+'%');fill.className='fill';fill.style.width=job.progress+'%';bar.append(fill);r.firstChild.append(bar);j.append(r);
 }
 }catch(e){message('Refresh failed: '+e.message,true)}
}
$('downloadForm').onsubmit=async e=>{e.preventDefault();try{const d=await request('zim/download',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({url:$('url').value.trim()})});message('Download started: '+d.filename);refresh()}catch(err){message(err.message,true)}};
$('uploadForm').onsubmit=e=>{e.preventDefault();const file=$('uploadFile').files[0];if(!file)return;
 const xhr=new XMLHttpRequest(),data=new FormData();data.append('file',file);$('uploadBar').hidden=false;
 xhr.upload.onprogress=ev=>{if(ev.lengthComputable){const n=Math.round(ev.loaded*100/ev.total);$('uploadFill').style.width=n+'%';$('uploadFill').textContent=n+'%'}};
 xhr.onload=()=>{let body={};try{body=JSON.parse(xhr.responseText)}catch{}message(xhr.status===200?'Upload completed':('Upload failed: '+(body.detail||xhr.status)),xhr.status!==200);$('uploadBar').hidden=true;refresh()};
 xhr.onerror=()=>{message('Upload network error',true);$('uploadBar').hidden=true};xhr.open('POST',api('zim/upload'));xhr.send(data);
};
refresh();setInterval(refresh,3000);
</script></body></html>'''


def main():
    parser = argparse.ArgumentParser(description='Kiwix ZIM management API')
    parser.add_argument('--port', type=int, default=8112)
    parser.add_argument('--storage-path', required=True)
    parser.add_argument('--max-upload-size', type=int, default=10000, help='MB')
    parser.add_argument('--host', default='0.0.0.0')
    args = parser.parse_args()
    global storage_path, max_upload_size
    storage_path = Path(args.storage_path).resolve()
    max_upload_size = args.max_upload_size * 1024 * 1024
    storage_path.mkdir(parents=True, exist_ok=True)
    logger.info('Storage: %s; minimum free space: %s', storage_path, size_fmt(MIN_FREE))
    scan_library()
    uvicorn.run(app, host=args.host, port=args.port, log_level='info', access_log=True)


if __name__ == '__main__':
    main()
