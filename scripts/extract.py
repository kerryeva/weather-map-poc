# SPDX-License-Identifier: GPL-2.0-only
"""独立的GPLv2 OM读取工具；通过普通Float32文件与其他进程交换公开气象数据。"""
from pathlib import Path
import json,sys,time
import numpy as np
import requests
from omfiles import OmFileReader

class RainSource:
    """OM 读取器按小块寻址。先取末尾索引，再合并相邻读取，避免每块一次请求。"""
    def __init__(self, session, url):
        self.session = session
        self.url = url
        self.blocks = []
        self.download_seconds = 0
        self.fetch(None, 128 * 1024)

    def fetch(self, start, length):
        suffix = start is None
        span = f'-{length}' if suffix else f'{start}-{start + length - 1}'
        headers = {'Range': 'bytes=' + span}
        if not suffix:
            headers['If-Match'] = self.etag
        began = time.monotonic()
        with self.session.get(self.url, headers=headers, stream=True, timeout=(15, 45)) as response:
            response.raise_for_status()
            if response.status_code != 206:
                raise ValueError('降水源未按范围返回数据')
            if suffix:
                self.length = int(response.headers['Content-Range'].split('/')[-1])
                self.etag = response.headers['ETag']
                start = max(0, self.length - length)
            end = min(self.length, start + length)
            expected = f'bytes {start}-{end - 1}/{self.length}'
            if response.headers['Content-Range'] != expected or response.headers['ETag'] != self.etag:
                raise ValueError('降水源文件版本或读取区间不一致')
            data = response.content
            if len(data) != end - start:
                raise ValueError('降水数据块下载不完整')
        self.download_seconds += time.monotonic() - began
        self.blocks.append((start, end, data))
        return data

    def size(self, path):
        return self.length

    def cat_file(self, path, start, end):
        for left, right, data in self.blocks:
            if left <= start and end <= right:
                return data[start-left:end-left]
        if not 0 <= start < end <= self.length:
            raise ValueError('降水索引超出文件范围')
        return self.fetch(start, max(end-start, 640 * 1024))[:end-start]

def accumulate_rain(current, urls):
    if len(urls) != 2:
        raise ValueError('GFS 三小时降水需要前两个小时的资料')
    sources = []
    previous = []
    with requests.Session() as session:
        for url in urls:
            source = RainSource(session, url)
            with OmFileReader.from_fsspec(source, url) as root:
                rain = root.get_child_by_name('precipitation').read_array((...,))
            previous.append(rain)
            sources.append({'url':url, 'etag':source.etag, 'variable':'precipitation',
                'bytes':sum(len(block) for _,_,block in source.blocks),
                'requests':len(source.blocks), 'download_seconds':source.download_seconds})
    for rain in [*previous, current]:
        if rain.shape != current.shape or not np.isfinite(rain).all() or rain.min() < 0:
            raise ValueError('GFS 小时降水网格不完整或数值无效')
    # 三项加完再转回 Float32，避免中间舍入使 1.3 + 0.9 + 0.3 低于 2.5 mm。
    total = previous[0].astype(np.float64)
    total += previous[1]
    total += current
    return total.astype('<f4'), sources

def main():
    source=Path(sys.argv[1]);fields=Path(sys.argv[2]);variables=json.loads(sys.argv[3]);lead=int(sys.argv[4])
    domain=sys.argv[5] if len(sys.argv)>5 else 'ecmwf_ifs025'
    shapes={'ecmwf_ifs025':(721,1440),'ncep_gfs025':(721,1440),'ncep_gfs013':(1536,3072)}
    if domain not in shapes:raise ValueError('不支持的源网格')
    fields.mkdir();rows=[]
    with OmFileReader(str(source)) as root:
        names={root.get_child_by_index(i).name for i in range(root.num_children)}
        for name in variables:
            if lead==0 and name=='precipitation':continue
            if name not in names:raise ValueError('源文件缺少变量：'+name)
            value=root.get_child_by_name(name).read_array((...,)).astype('<f4')
            if value.shape!=shapes[domain]:raise ValueError(domain+' 原生网格尺寸变化')
            extra={}
            if name=='precipitation' and domain=='ncep_gfs013':
                value,extra['rain_sources']=accumulate_rain(value,sys.argv[6:])
            if np.isinf(value).any() or not np.isfinite(value).any():raise ValueError('变量无效：'+name)
            value.tofile(fields/(name+'.f32'))
            rows.append({'variable':name,'shape':list(value.shape),'finite':int(np.isfinite(value).sum()),
                'min':float(np.nanmin(value)),'max':float(np.nanmax(value)),**extra})
    (fields/'metadata.json').write_text(json.dumps(rows)+'\n')

if __name__=='__main__':main()
