"""IFS 全批处理入口：冻结起报、逐时次处理、磁盘保险丝、校验后发布。"""
from pathlib import Path
from datetime import datetime,timezone
import argparse,hashlib,json,os,re,shutil,signal,subprocess,sys,threading,time,traceback
import requests
from storage import PREFIX,Publisher,LocalStore,R2Store,SafetyStop,encoded,digests,shard_budget,retained_bytes,transient_error,reserved_class_a

ROOT=Path(__file__).resolve().parents[1]
from model_sources import BASE as SPATIAL,definition as product_definition,discover,model_plan,build_plan
SOURCE=SPATIAL+'ecmwf_ifs025/'
UTC=timezone.utc
FULL_LEADS=list(range(0,97,3))
STOP_DETAIL={}
# 四片并行后每片只有 9 个时次、5 小时上限摊下来每时次约 33 分钟，阶段预算可以按实测放宽：
# 抽取、重网格各 10 分钟，渲染 20 分钟；单时次总预算 25 分钟，9 个时次最多 3.75 小时，
# 仍留出整批熔断（5 小时）的余量。超时不再当作安全停止，而是重试一次后跳过该时次。
STAGE_BUDGETS={'extract':600,'regrid':600,'render':1200}
STAGE_RETRY_FACTOR=1.5
TIMESTEP_BUDGET=1500

class StageTimeout(SafetyStop):
    """单个处理阶段超时：可换更宽松的预算重试一次；仍超时则跳过本时次，不拖死整批。"""

class StageFailure(SafetyStop):
    """单个处理阶段非零退出：同样重试一次，仍失败就跳过本时次，让其余时次照常发布。"""

MAX_SKIPS=2

def shard_leads(index,count):
    """把完整时次表切成等长的连续分片，最后一片可能更短。"""
    if not 1<=count<=16 or not 0<=index<count:raise SafetyStop('分片参数只允许序号小于总数且总数不超过16')
    chunk=-(-len(FULL_LEADS)//count)
    return FULL_LEADS[index*chunk:(index+1)*chunk]

def public_error(error,mode):
    """公开日志只保留可安全展示的原因：SafetyStop 的中文说明，或异常类型加 SDK 错误码。

    连接超时一类的 SDK 异常没有 response，这里必须容忍，否则报错格式化本身会把真实原因顶掉。
    """
    code=(getattr(error,'response',None) or {}).get('Error',{}).get('Code','')
    safe_code=code if isinstance(code,str) and re.fullmatch('[A-Za-z0-9_.-]{1,60}',code) else ''
    if isinstance(error,SafetyStop) or mode!='r2':return str(error)
    return type(error).__name__+(':'+safe_code if safe_code else '')

def stop_detail(error,mode):
    """云端可公布的原因：计划内停止用原文；SDK 错误只留类型与错误码；其余保留一句消息。

    旧实现的未知异常只打印类型名，云端日志因此无法区分「渲染崩了」与「收尾写索引崩了」；
    这里对非 SDK 异常补上消息，SDK 异常仍按 public_error 脱敏。
    """
    try:
        if isinstance(error,SafetyStop) or mode!='r2':return str(error) or type(error).__name__
        if type(error).__module__.split('.')[0] in ('botocore','boto3'):return public_error(error,mode)
        message=' '.join(str(error).split())[:200]
        return f'{type(error).__name__}：{message}' if message else type(error).__name__
    except Exception:
        # 诊断代码自己出错不能顶掉真实原因。
        return type(error).__name__

TRANSIENT_CODES=('InternalError','ServiceUnavailable','SlowDown','RequestTimeout','Throttling','RequestTimeTooSkewed','500','502','503','504')

def transient_storage_error(error):
    """存储服务的临时故障（5xx 或限流）。

    R2 偶发 InternalError 时，最合理的处理是稍后重试，而不是把已跑完的批次判红：
    发布对象按内容寻址，重试要么命中已有对象、要么补齐缺的那几个。
    """
    return transient_error(error)

def error_frames(error,limit=8):
    """只暴露本仓库内的调用位置，用来从云端日志直接定位；不含参数、响应体与凭据。"""
    rows=[]
    for frame in traceback.extract_tb(error.__traceback__):
        path=Path(frame.filename)
        try:inside=path.resolve().is_relative_to(ROOT)
        except (OSError,ValueError):inside=False
        if not inside:continue
        rows.append(f'{path.resolve().relative_to(ROOT).as_posix()}:{frame.lineno} {frame.name}()')
    return rows[-limit:]

def step_summary(lines):
    """关键结论写入 GitHub job summary；本地运行没有该环境变量时静默跳过。"""
    path=os.environ.get('GITHUB_STEP_SUMMARY')
    if not path:return
    try:
        with open(path,'a',encoding='utf-8') as stream:stream.write('\n'.join(lines)+'\n')
    except OSError:
        # 摘要写不进去不影响生产，只失去可读性。
        pass

def directory_bytes(root):
    total=0
    for folder,_,files in os.walk(root,followlinks=False):
        for name in files:
            path=Path(folder)/name
            try:
                if not path.is_symlink():total+=path.stat().st_size
            except FileNotFoundError:
                # 采样时生产子进程可能刚完成正常清理，不把这一竞争当磁盘错误。
                continue
    return total

class BatchProgress:
    """主线程切换阶段，磁盘采样线程每分钟读取一次当前进度。"""
    def __init__(self,model,shard,report):
        self.label=model + (f' 分片 {shard}' if shard else '')
        self.report=report
        self.total=len(report['plan'])
        self.stage('准备批次')

    def counts(self):
        times=self.report['times']
        completed=len(times)
        reused=sum(1 for row in times if row.get('resumed'))
        return f'完成 {completed}/{self.total}｜复用 {reused}｜新生成 {completed-reused}｜剩余 {self.total-completed}'

    def stage(self,name,lead=None):
        title=f'F{lead:03} {name}' if lead is not None else name
        counts=self.counts()
        self.current=(title,time.monotonic(),counts)
        print(f'[{self.label}] {title}｜{counts}',flush=True)

    def heartbeat(self,free,size):
        title,started,counts=self.current
        elapsed=int(time.monotonic()-started)
        resources=f'磁盘可用 {free/2**30:.1f} GiB｜工作目录 {size/2**30:.2f} GiB'
        if sys.platform=='linux':
            try:
                memory=Path('/proc/meminfo').read_text()
                available=re.search(r'^MemAvailable:\s+(\d+)',memory,re.MULTILINE)
                if available:
                    resources+=f'｜内存可用 {int(available[1])/2**20:.1f} GiB'
                resources+=f'｜1 分钟平均负载 {os.getloadavg()[0]:.2f}（{os.cpu_count()} 核）'
            except OSError as error:
                # 可选的系统指标读不到时，不触发磁盘监控的安全停止。
                resources+=f'｜系统指标读取失败 {type(error).__name__}'
        print(f'[{self.label}] 心跳｜{title} 已用 {elapsed} 秒｜{counts}｜{resources}',flush=True)

class DiskMonitor:
    def __init__(self,work,min_free=2_000_000_000,max_work=8_000_000_000,progress=None):
        self.work=work;self.min_free=min_free;self.max_work=max_work
        self.progress=progress
        self.next_heartbeat=time.monotonic()+60
        self.initial_free=shutil.disk_usage(work).free;self.lowest_free=self.initial_free;self.peak_work=0
        self.error=None;self.child=None;self.done=threading.Event();self.thread=None

    def sample(self):
        free=shutil.disk_usage(self.work).free
        # 目录扫描按两秒采样；不是对每个瓦片执行一次扫描。
        size=directory_bytes(self.work)
        self.lowest_free=min(self.lowest_free,free);self.peak_work=max(self.peak_work,size)
        if free<self.min_free:self.error='临时磁盘剩余空间低于保留量'
        if size>self.max_work:self.error='工作目录超过安全容量'
        child=self.child
        if self.error and child and child.poll() is None:
            try:os.killpg(child.pid,signal.SIGTERM)
            except ProcessLookupError:pass
        return free,size

    def stage(self,name):
        if self.progress:
            self.progress.stage(name,self.progress.report['current_lead'])

    def check(self):
        if self.error:raise SafetyStop(self.error)

    def __enter__(self):
        self.sample();self.check()
        def watch():
            while not self.done.wait(2):
                try:
                    free,size=self.sample()
                    # 主线程也会主动采样，只有后台线程负责发心跳。
                    now=time.monotonic()
                    if self.progress and now>=self.next_heartbeat:
                        self.next_heartbeat=now+60
                        self.progress.heartbeat(free,size)
                except OSError as error:
                    self.error=f'磁盘采样或心跳输出失败：{error}'
        self.thread=threading.Thread(target=watch,daemon=True);self.thread.start();return self

    def __exit__(self,*unused):
        self.done.set();self.thread.join();self.sample()
        if not unused[0]:self.check()

    def metrics(self):
        return {'initial_free_bytes':self.initial_free,'lowest_free_bytes':self.lowest_free,
            'observed_peak_work_bytes':self.peak_work,'sampling_seconds':2,
            'min_free_bytes':self.min_free,'max_work_bytes':self.max_work,
            'note':'工作目录为抽样峰值；不包含目录外依赖、操作系统和其他进程占用。磁盘剩余量包含同一文件系统所有占用。'}

def log_tail(log,lines=12,width=240):
    """失败时把子进程日志的末尾带回标准输出：否则云端只看到「退出码 1」，无从判断原因。"""
    try: rows=log.read_text(errors='replace').splitlines()[-lines:]
    except OSError: return []
    return [row[:width] for row in rows]

def execute(command,monitor,log,timeout=1200,label='处理阶段'):
    start=time.monotonic()
    with log.open('w') as stream:
        child=subprocess.Popen(command,stdout=stream,stderr=subprocess.STDOUT,start_new_session=True,cwd=ROOT)
        monitor.child=child
        try:
            while child.poll() is None:
                monitor.check()
                if time.monotonic()-start>timeout:
                    raise StageTimeout(f'{label}超时：已用{int(time.monotonic()-start)}秒，预算{timeout}秒')
                time.sleep(.2)
            monitor.check()
            if child.returncode:
                # 并行处理器失败时，清理同一进程组里的孙进程，不能留下几何任务继续占用CPU。
                try:os.killpg(child.pid,signal.SIGTERM)
                except ProcessLookupError:pass
                for row in log_tail(log):print('  | '+row,flush=True)
                raise StageFailure(f'{label}退出码 {child.returncode}')
        finally:
            if child.poll() is None:
                try:os.killpg(child.pid,signal.SIGTERM)
                except ProcessLookupError:pass
                try:child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:os.killpg(child.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    child.wait()
            monitor.child=None
    return time.monotonic()-start

def execute_stage(command,monitor,log,budget,label,reset=None,deadline=None,on_failure=None):
    """阶段超时按 1.5 倍预算重试一次；仍超时抛 StageTimeout，由主循环跳过本时次。

    每个阶段实际可用时间还会被「本时次剩余预算」截断，因此放宽阶段预算不会超过
    整批熔断，也不会让一个坏时次吃掉后面时次的时间。"""
    # 与下载耗时口径一致，包含失败尝试和重试前的清理时间。
    started=time.monotonic()
    for attempt,seconds in enumerate((budget,int(budget*STAGE_RETRY_FACTOR)),1):
        allowance=seconds
        if deadline is not None:allowance=min(seconds,max(0,deadline-time.monotonic()))
        if allowance<1:raise StageTimeout(f'{label}超时：本时次预算已用完')
        try:
            stage=f'{label}（第{attempt}次）'
            monitor.stage(stage)
            execute(command,monitor,log,timeout=int(allowance),label=stage)
            return time.monotonic()-started
        except (StageTimeout,StageFailure) as error:
            if on_failure is not None:on_failure(error)
            if attempt>1:raise
            # 重试用干净目录，避免上一次的半个输出被当成成品。
            if reset is not None:reset()
            monitor.sample();monitor.check()

def retry_skipped(failures,plan,run_one,started,keep_going=None,now=time.monotonic,limit=5*3600,reserve=600,log=print):
    """整批跑完后，对跳过的时次再试一次；时间预算见底或租约易主就不再尝试。

    run_one(item) 返回 None 表示成功、返回原因字符串表示仍失败。list 原地更新：
    重试成功的从 failures 移除，仍失败的把原因刷新为最新一次。返回恢复的时次列表。"""
    recovered=[]
    for row in list(failures):
        if now()-started>limit-reserve:break
        if keep_going is not None and not keep_going():break
        item=next((x for x in plan if x['lead']==row['lead']),None)
        if item is None:continue
        log(json.dumps({'lead':row['lead'],'status':'retry'},ensure_ascii=False),flush=True)
        reason=run_one(item)
        if reason is None:
            failures.remove(row);recovered.append(row['lead'])
            log(json.dumps({'lead':row['lead'],'status':'recovered'},ensure_ascii=False),flush=True)
        else:
            row['reason']=reason
    return recovered

def _download_once(url,path,monitor,session):
    start=time.monotonic();part=path.with_suffix('.part')
    with session.get(url,stream=True,timeout=(15,90)) as response:
        response.raise_for_status();expected=int(response.headers.get('Content-Length','0'))
        if not 0<expected<2_000_000_000:raise SafetyStop('源文件大小未知或过大')
        if shutil.disk_usage(path.parent).free<expected+monitor.min_free:
            raise SafetyStop('下载源文件将侵占磁盘保留空间')
        digest=hashlib.sha256();size=0
        with part.open('wb') as stream:
            for chunk in response.iter_content(1024*1024):
                monitor.check();stream.write(chunk);digest.update(chunk);size+=len(chunk)
                if size>expected:raise ValueError('源文件长度超出声明')
        if size!=expected:raise ValueError('源文件下载不完整')
        part.replace(path)
        return {'url':url,'bytes':size,'sha256':digest.hexdigest(),'etag':response.headers.get('ETag'),'last_modified':response.headers.get('Last-Modified'),
            'download_seconds':time.monotonic()-start}

def download(url,path,monitor,session):
    start=time.monotonic()
    for attempt in (1,2):
        try:
            monitor.stage(f'下载 {path.stem}（第{attempt}次）')
            result=_download_once(url,path,monitor,session)
            return {**result,'attempts':attempt,'download_seconds':time.monotonic()-start}
        except (requests.RequestException,ValueError):
            path.with_suffix('.part').unlink(missing_ok=True)
            if attempt==2:raise
            monitor.check();time.sleep(3)

def grid_sources(sources):
    return [{k: row[k] for k in ('domain','url','bytes','etag','sha256','variable') if k in row}
            for row in sources]


def forecast_inputs(output, run_id, manifest, definition, packed=None):
    model, lead = manifest['model'], manifest['lead']
    cycle = datetime.fromisoformat(manifest['run']).astimezone(UTC).strftime('%Y%m%d%H')
    if run_id != cycle + '-' + manifest['processing_sha256'][:12] or manifest['profile'] != 'full':
        raise ValueError('仅发布对应地图批次的完整产品格点')
    fields = {f['variable']: f['domain'] for f in definition['fields']
              if lead or f['variable'] != 'precipitation'}
    sources = grid_sources(manifest['sources'])
    if packed is None:
        # 复用地图时只从同一份原资料的本机打包结果补发，不重新下载或制图。
        directory = output / model.lower() / cycle / f'F{lead:03}'
        candidates = sorted(directory.glob('local-*/index.json'),
                            key=lambda path: path.stat().st_mtime_ns, reverse=True)
        folder = next((p.parent for p in candidates
                       if json.loads(p.read_bytes())['sources'] == sources), None)
    else:
        folder = Path(packed['folder'])
    return folder, model, run_id, lead, sources, fields


def publish_forecast(root, output, run_id, manifest, definition, protected, reserve, packed=None):
    from grid_publish import publish

    args = forecast_inputs(output, run_id, manifest, definition, packed)
    return publish(root, *args, protected=[output, *protected], reserve=reserve)


def pack_forecast_domain(job, domain, native, om, names, sources, final):
    # OM 单位读取与压缩留在独立进程，超时或解码库退出不进入制图重试。
    request = dict(job, domain=domain, native=str(native), om=str(om), names=names, final=final,
                   sources=grid_sources(sources))
    result = subprocess.run([sys.executable, str(ROOT/'scripts/grid_forecast.py')],
                            input=json.dumps(request), capture_output=True, text=True, timeout=60)
    if result.returncode:
        raise ValueError(result.stderr.strip().splitlines()[-1] if result.stderr else
                         f'格点子进程退出 {result.returncode}')
    return json.loads(result.stdout)


def prepare_fields(item,spec,current,monitor,session,log_dir,deadline=None,grid_job=None,*,repair_sources=None):
    fields=current/'fields'
    lead=item['lead']
    sources=[];source_fields=[];extract_seconds=0;regrid_seconds=0
    for position, source in enumerate(item['sources'], start=1):
        domain=source['domain'];native=current/domain;om=current/(domain+'.om')
        metrics=download(source['url'],om,monitor,session)
        names=[f['variable'] for f in spec['fields'] if f['domain']==domain]
        extract_seconds+=execute_stage([sys.executable,str(ROOT/'scripts/extract.py'),str(om),str(native),json.dumps(names),str(lead),domain,*source.get('rain_urls',[])],
            monitor,log_dir/f'F{lead:03}-{domain}-extract.log',STAGE_BUDGETS['extract'],'抽取',
            reset=lambda: shutil.rmtree(native,ignore_errors=True),deadline=deadline)
        entries=json.loads((native/'metadata.json').read_text())
        first_source = len(sources)
        sources.append({**source,**metrics})
        for row in entries:
            for extra in row.pop('rain_sources',[]):
                sources.append({'domain':domain,**extra})
                extract_seconds-=extra['download_seconds']
        source_fields.extend([{**row,'domain':domain} for row in entries])
        if repair_sources is not None:
            original = [s for s in repair_sources if s['domain'] == domain]
            if grid_sources(sources[first_source:]) != original:
                raise ValueError(f'{domain} 原资料版本已变化，停止补生成')
        if grid_job and 'result' not in grid_job:
            started = time.monotonic()
            try:
                expected = [name for name in names if lead or name != 'precipitation']
                final = position == len(item['sources'])
                result = pack_forecast_domain(grid_job, domain, native, om, expected,
                                              sources[first_source:], final)
                if final:
                    grid_job['result'] = result
                else:
                    grid_job['previous'] = result
            except (OSError, ValueError, subprocess.TimeoutExpired) as error:
                grid_job['result'] = dict(status='failed', domain=domain, error=str(error))
                print(f'F{lead:03} {domain} 格点失败，继续制图：{error}', file=sys.stderr)
            # 格点等待时间不占用原有制图时限。
            elapsed = time.monotonic() - started
            grid_job['elapsed'] += elapsed
            if deadline is not None:
                deadline += elapsed
        om.unlink()
        if repair_sources is not None:
            shutil.rmtree(native)
            continue
        config=current/'regrid.json';config.write_text(json.dumps({'inputDir':str(native),'outputDir':str(fields),'domain':domain}))
        regrid_seconds+=execute_stage(['node',str(ROOT/'scripts/regrid.mjs'),str(config)],monitor,
            log_dir/f'F{lead:03}-{domain}-regrid.log',STAGE_BUDGETS['regrid'],'重网格',deadline=deadline)
        shutil.rmtree(native);monitor.sample();monitor.check()
    return sources,source_fields,extract_seconds,regrid_seconds

def repair_forecast(item, definition, manifest, output, protected, session):
    # 只接受模式计划生成的源地址。逐域核对原资料后补打包，不重采样或制图。
    import tempfile

    run = datetime.fromisoformat(manifest['run']).astimezone(UTC)
    if item['valid'] != manifest['valid']:
        raise ValueError('补生成时次与原地图不符')
    with tempfile.TemporaryDirectory() as tmp, DiskMonitor(Path(tmp)) as monitor:
        job = dict(model=manifest['model'], cycle=run.strftime('%Y%m%d%H'),
                   run=run.isoformat().replace('+00:00','Z'), lead=item['lead'],
                   valid=item['valid'], output=str(output), protected=[str(p) for p in protected],
                   reserve=monitor.min_free, elapsed=0)
        prepare_fields(item, definition, Path(tmp), monitor, session, Path(tmp),
                       grid_job=job, repair_sources=grid_sources(manifest['sources']))
    if job['result']['status'] != 'verified':
        raise ValueError(job['result']['error'])
    return job['result']


def parse_leads(value):
    if value=='all':return list(range(0,97,3))
    try:return [int(s) for s in value.split(',')]
    except ValueError as error:raise argparse.ArgumentTypeError('时次应为 all 或 0,3,6 等整数清单') from error

def valid_time_manifest(value,definition,lead,fingerprint):
    if value.get('processing_sha256')!=fingerprint:return False
    rows=value.get('products',[])
    if [r.get('key') for r in rows]!=[p['key'] for p in definition['products']]:
        raise SafetyStop('恢复用清单缺少产品，禁止跳过本时次')
    for row in rows:
        if row.get('status')=='not_applicable':
            if lead!=0 or '-rain-' not in row['key']:raise SafetyStop('恢复清单含异常跳过项')
        elif row.get('status')!='verified' or not re.fullmatch('[a-f0-9]{32}',row.get('md5','')) or row.get('bytes',0)<=0:
            raise SafetyStop('恢复清单校验信息异常')
    return True

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work',type=Path,required=True)
    parser.add_argument('--report',type=Path,required=True)
    parser.add_argument('--model',choices=['IFS','GFS'],help='独立发布指定模式；省略则沿用旧IFS测试入口')
    parser.add_argument('--mode',choices=['discard','local','r2'],default='discard')
    parser.add_argument('--output',type=Path)
    parser.add_argument('--grid-repair',action='store_true',help='地图复用且本机及格点桶均缺数据时，允许重取缺失时效的同版原资料')
    parser.add_argument('--grid-store',type=Path,help='本地格点发布演练目录，仅配合 local 和 --grid-output')
    parser.add_argument('--grid-output',type=Path,help='另存本地原生格点，默认关闭')
    parser.add_argument('--bucket',default=os.environ.get('R2_BUCKET',''))
    parser.add_argument('--metadata',type=Path)
    parser.add_argument('--leads',default='all')
    parser.add_argument('--profile',choices=['full','500hpa'],default='full')
    parser.add_argument('--maxzoom',type=int,default=5)
    parser.add_argument('--product-workers',type=int,default=1)
    parser.add_argument('--plan-only',action='store_true')
    parser.add_argument('--shard',default=None,help='分片序号/总数，例如 2/4')
    parser.add_argument('--byte-budget',type=int,default=None,help='本进程允许写入的字节上限')
    parser.add_argument('--skip-prepare',action='store_true',help='不清理旧批次，仅追加本分片时次')
    parser.add_argument('--prepare-only',action='store_true',help='只准备批次（取租约、清旧批、写进度）后退出')
    args=parser.parse_args()
    if not 0<=args.maxzoom<=5:parser.error('缩放层级只允许0至5')
    if not 1<=args.product_workers<=4:parser.error('产品并行数只允许1至4')
    shard=None
    if args.shard:
        try:index_text,count_text=args.shard.split('/');shard=(int(index_text),int(count_text))
        except ValueError:parser.error('分片参数格式为 序号/总数')
        try:expected=shard_leads(*shard)
        except SafetyStop as error:parser.error(str(error))
        if not expected:parser.error('该分片没有时次')
    if args.byte_budget is not None and args.byte_budget<=0:parser.error('字节预算必须为正数')
    work=args.work.resolve();report_path=args.report.resolve()
    if report_path.is_relative_to(work):parser.error('报告必须放在清理目录之外')
    if args.mode=='local' and not args.output:parser.error('local 模式需要 --output')
    if args.output and (args.output.resolve().is_relative_to(work) or work.is_relative_to(args.output.resolve())):
        parser.error('本地存储与临时工作目录不能互相包含')
    work.mkdir(parents=True,exist_ok=True);report_path.parent.mkdir(parents=True,exist_ok=True)
    marker=work/'.weather-map-batch-owner'
    if any(work.iterdir()) and not marker.exists():raise SafetyStop('工作目录非空且不归本程序所有')
    marker.write_text('open-weather-map-batch-v1\n')
    # 同一工作目录不能并发执行；远端另由 GitHub concurrency 和存储租约约束。
    import fcntl
    lock=(work/'.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    session=requests.Session()
    model=args.model or 'IFS'
    prefix=PREFIX
    leads=parse_leads(args.leads)
    if shard and args.leads=='all':leads=expected
    definition=product_definition(model,args.profile)
    if args.model:
        complete=args.profile=='full' and leads==FULL_LEADS
        partial=bool(shard) and args.profile=='full' and leads==expected
        if args.mode=='r2' and not ((args.profile=='500hpa' and leads==[0]) or complete or partial):
            parser.error('R2发布支持500hPa/F000首图、完整产品全时次或单个分片')
        scope='full' if complete or partial else 'preview'
        prefix=f'weather-v1/{model.lower()}/{scope}/'
        if args.metadata:
            bundle=json.loads(args.metadata.read_text())
            candidates={domain:[meta] for domain,meta in bundle.items()}
        else:
            candidates=discover(definition,session)
        run,plan,meta=model_plan(definition,candidates,leads)
    else:
        if args.metadata:meta=json.loads(args.metadata.read_text())
        else:
            response=session.get(SOURCE+'latest.json',timeout=(15,60));response.raise_for_status();meta=response.json()
        run,plan=build_plan(meta,leads)
        for item in plan:
            item['sources']=[{'domain':'ecmwf_ifs025','url':item['url']}]
    # 分片共用同一个起报与指纹，否则 4 个分片会各算出一个 run_id。
    processing={'model':model,'profile':args.profile,'maxzoom':args.maxzoom,'leads':FULL_LEADS if shard else [x['lead'] for x in plan],
        'products':definition['products'],'line_sigma':2,'rain_trace_kernel':[1,4,6,4,1],'rain_display_subdivision':2,'cape_sigma':.5,'other_fill_sigma':2,
        'version':'weather-tiles-v1' if args.model else 'ifs-batch-v1','source_code_sha256':source_fingerprint()}
    processing['product_workers']=args.product_workers
    if model=='GFS' and args.profile=='full':
        processing['rain_accumulation_hours']=3
    fingerprint=hashlib.sha256(encoded(processing)).hexdigest()
    run_id=run.strftime('%Y%m%d%H')+'-'+fingerprint[:12]
    report={'status':'planned','mode':args.mode,'run':run.isoformat(),'run_id':run_id,'processing_sha256':fingerprint,
        'processing':processing,'plan':plan,'source_metadata':meta,'times':[],
        'scope':'容量与运行稳定性测试；未构成业务平滑质量验收或实际宿主性能验收。',
        'fuse_scope':'R2 容量检查覆盖目标桶全部对象；批次数与上传操作预算仅管理本程序测试前缀。未限制其他桶、其他生产者及终端 B 类读取。'}
    def save():report_path.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    save()
    if args.plan_only:
        print(json.dumps({'status':'planned','run':report['run'],'times':len(plan),'products':len(definition['products']),'fields':len(definition['fields'])}));return
    progress=BatchProgress(model,args.shard,report)
    monitor=DiskMonitor(work,progress=progress);publisher=None;lease=None;heartbeat=None;started=time.monotonic()
    try:
        with monitor:
            if args.mode!='discard':
                if args.mode=='local':
                    store=LocalStore(args.output,prefix=prefix)
                elif args.model:
                    store=model_store(model,prefix)
                else:
                    store=R2Store(args.bucket)
                lease=acquire_lease_wait(store,shard)
                if not isinstance(store,LocalStore):
                    heartbeat=LeaseHeartbeat(store,lease,key=lease_key(shard)).start()
                    # 取消时先走 finally 释放租约，而不是留下长时间的空锁。
                    def _terminate(signum,frame):
                        raise SafetyStop('收到终止信号，提前收尾')
                    signal.signal(signal.SIGTERM,_terminate)
                publisher=Publisher(store)
                # 分片模式下每个进程只按自己的额度写入，总和由 shard_budget 保证不越红线。
                if args.byte_budget is not None:publisher.budget=args.byte_budget
                elif shard:publisher.budget=shard_budget(shard[1],retained_bytes(publisher,run_id))
                active=(publisher.available or {}).get('run_id','')
                if active[:10]>run_id[:10]:
                    raise SafetyStop('已有更新起报正在发布')
                if publisher.latest and publisher.latest['run']>report['run']:
                    raise SafetyStop('不允许以旧起报覆盖更新的完整资料')
                # ListObjects 属于A类，不可把所有读取都算作B类。按可能的分页数保守预留。
                reserved_a=reserved_class_a(len(definition['products']),0 if args.prepare_only else len(plan),len(publisher.objects))
                publisher.reserve_operations(datetime.now(UTC).date().isoformat(),reserved_a)
                if args.skip_prepare:
                    # 旧批次只由 0 号分片清理；其余分片先等它写出准备标记，绝不删除他人成果。
                    wait_for_prepare(publisher.store,prefix,run_id)
                    publisher.target=run_id
                else:
                    if isinstance(lease,str) and foreign_leases(publisher.store,lease):
                        raise SafetyStop('其他任务仍在写入，暂不清理旧批次')
                    publisher.prepare(run_id)
                progress_key=prefix+f'runs/{run_id}/progress.json' if not shard else prefix+f'runs/{run_id}/progress-p{shard[0]}.json'
                publisher.put_json(progress_key,{'run':report['run'],'processing_sha256':fingerprint,'processor_commit':os.environ.get('PROCESSOR_COMMIT'),'status':'incomplete',
                    'shard':args.shard,'leads':[x['lead'] for x in plan]})
                if args.prepare_only:
                    report['status']='prepared';save()
                    step_summary(['### 批次准备完成','',f"- 模式：{model}｜起报：{report['run']}",f"- run_id：{run_id}",f"- 时次：{len(plan)}"])
                    print(json.dumps({'status':'prepared','run_id':run_id,'leads':len(plan),'run':report['run']}));return
            report['status']='running';failures=[];report['failures']=failures;save()
            def publish_grids(item, manifest, packed=None):
                if not args.grid_store or args.mode != 'local':
                    return
                started_at = time.monotonic()
                try:
                    if not args.grid_output:
                        raise ValueError('格点发布需要 --grid-output')
                    from grid_publish import NeedsGridData

                    def publish_local(data):
                        return publish_forecast(args.grid_store, args.grid_output, run_id,
                                                manifest, definition, [work, args.output],
                                                monitor.min_free, data)
                    try:
                        result = publish_local(packed)
                    except NeedsGridData:
                        if not args.grid_repair or packed is not None:
                            raise
                        data = repair_forecast(item, definition, manifest, args.grid_output,
                                               [work, args.output, args.grid_store], session)
                        result = publish_local(data)
                        result['regenerated'] = True
                except Exception as error:
                    # 格点发布边界独立记录错误，不进入地图的重试与停机处理。
                    result = dict(status='failed', error=str(error))
                    print(f"格点发布失败：{error}", file=sys.stderr)
                report.setdefault('grid_publications', []).append(dict(
                    lead=manifest['lead'], elapsed=time.monotonic()-started_at, **result))

            def process(item):
                """处理单个时次：成功写入 report['times'] 并返回 None，失败返回原因字符串。"""
                lead=item['lead'];time_key=prefix+f'runs/{run_id}/F{lead:03}/';manifest_key=time_key+'manifest.json'
                if publisher:
                    progress.stage('检查已有成品',lead)
                    existing=publisher.store.read_json(manifest_key)
                    if existing and valid_time_manifest(existing,definition,lead,fingerprint) and all(publisher.matches(r['object_key'],r['bytes'],r['md5']) for r in existing['products'] if r['status']=='verified'):
                        publisher.publish_time(existing)
                        publish_grids(item, existing)
                        report['times'].append({**existing,'resumed':True});save()
                        progress.stage('已复用',lead)
                        return None
                # 前次失败遗留也只清理本程序标记下的当前时次，不删除任何源项目文件。
                current=work/'current'
                if current.exists():shutil.rmtree(current)
                current.mkdir();outputs=current/'output';scratch=current/'scratch'
                report['current_lead']=lead;report['disk']=monitor.metrics();save()
                time_start=time.monotonic()
                try:
                    deadline=time_start+TIMESTEP_BUDGET
                    grid_job = None
                    if args.grid_output:
                        grid_job = dict(model=model, cycle=run.strftime('%Y%m%d%H'),
                                        run=report['run'].replace('+00:00','Z'), lead=lead,
                                        valid=item['valid'], output=str(args.grid_output),
                                        protected=[str(work)], reserve=monitor.min_free, elapsed=0)
                        if args.mode == 'r2':
                            grid_job['reserve'] += monitor.max_work
                        if args.mode == 'local':
                            grid_job['protected'].append(str(args.output))
                            if args.grid_store:
                                grid_job['protected'].append(str(args.grid_store))
                    sources,source_fields,extraction_seconds,regrid_seconds=prepare_fields(
                        item,definition,current,monitor,session,report_path.parent,deadline=deadline,grid_job=grid_job)
                    if grid_job:
                        deadline += grid_job['elapsed']
                        report.setdefault('grids', []).append(dict(
                            lead=lead, elapsed=grid_job['elapsed'], **grid_job['result']))
                    job={'model':model,'cycle':run.strftime('%Y%m%d%H'),'fieldsDir':str(current/'fields'),'scratchDir':str(scratch),'outputDir':str(outputs),
                        'profile':args.profile,'lead':lead,'maxzoom':args.maxzoom,'python':sys.executable,'productWorkers':args.product_workers}
                    config=current/'job.json';config.write_text(json.dumps(job))
                    render_script='render-pool.mjs' if args.product_workers>1 else 'render.mjs'
                    render_log=report_path.parent/f'F{lead:03}.log'
                    def record_render_failure(error):
                        # 同一日志文件在重试时会被重写，保留本时次第一次失败的现场。
                        errors=report.setdefault('first_render_errors',{})
                        key=f'F{lead:03}'
                        if key not in errors:
                            errors[key]={'reason':str(error),'details':log_tail(render_log)}
                            save()
                    render_seconds=execute_stage(['node','--max-old-space-size=4096',str(ROOT/'scripts'/render_script),str(config)],monitor,
                        render_log,STAGE_BUDGETS['render'],'渲染',deadline=deadline,on_failure=record_render_failure)
                    monitor.stage('校验成品')
                    rows=json.loads((outputs/'products.json').read_text())
                    if [r['key'] for r in rows]!=[r['key'] for r in definition['products']]:
                        raise ValueError('生成清单缺少产品或顺序异常')
                    files=[];verify_start=time.monotonic()
                    for row in rows:
                        if row['status']=='not_applicable':
                            if lead!=0 or '-rain-' not in row['key']:raise ValueError('不允许静默跳过产品')
                            continue
                        path=Path(row['file']);sha,md5=digests(path)
                        if row['status']!='verified' or sha!=row['sha256'] or path.stat().st_size!=row['bytes']:
                            raise ValueError('上传前成品校验不一致')
                        row['md5']=md5;row['object_key']=time_key+path.name;files.append((row['object_key'],path))
                    verify_seconds=time.monotonic()-verify_start;reserve_seconds=0
                    if publisher:
                        monitor.stage('上传成品')
                        reserve_start=time.monotonic();publisher.reserve_time(files);reserve_seconds=time.monotonic()-reserve_start
                    upload_start=time.monotonic()
                    for row in rows:
                        if row['status']!='verified':continue
                        if publisher and not publisher.matches(row['object_key'],row['bytes'],row['md5']):
                            publisher.put(row['object_key'],Path(row['file']),immutable=True)
                        row.pop('file',None)
                    upload_seconds=time.monotonic()-upload_start
                    one={**item,'model':model,'run':report['run'],'profile':args.profile,'processing_sha256':fingerprint,'products':rows,'source':sources[0],'sources':sources,'source_fields':source_fields,
                        'product_bytes':sum(r.get('bytes',0) for r in rows),'rain_accumulation_hours':3 if lead and args.profile=='full' else None}
                    one['timings']={'regrid_seconds':regrid_seconds,'download_seconds':sum(s['download_seconds'] for s in sources),'extraction_seconds':extraction_seconds,
                        'render_seconds':render_seconds,'pre_upload_verify_seconds':verify_seconds,
                        'storage_backend':args.mode,'storage_snapshot_and_reservation_seconds':reserve_seconds,'product_upload_seconds':upload_seconds if publisher else 0}
                    publish_start=time.monotonic()
                    if publisher:
                        monitor.stage('发布时效清单')
                        publisher.put_json(manifest_key,one)
                        publisher.publish_time(one)
                    one['timings']['catalog_publish_seconds']=time.monotonic()-publish_start if publisher else 0
                    one['timings']['time_until_ready_seconds']=time.monotonic()-time_start if publisher else None
                    if grid_job and grid_job['result']['status'] == 'verified':
                        publish_grids(item, one, grid_job['result'])
                    report['times'].append(one);monitor.sample();monitor.check()
                    report['disk']=monitor.metrics();report['elapsed_seconds']=time.monotonic()-started;save()
                    cleanup_start=time.monotonic();shutil.rmtree(current)
                    one['timings']['cleanup_seconds']=time.monotonic()-cleanup_start
                    one['timings']['time_total_seconds']=time.monotonic()-time_start;save()
                    timings=one['timings']
                    monitor.stage(f"已生成｜下载 {timings['download_seconds']:.1f}s｜抽取 {extraction_seconds:.1f}s"
                        f"｜重网格 {regrid_seconds:.1f}s｜渲染 {render_seconds:.1f}s｜校验 {verify_seconds:.1f}s"
                        f"｜存储预留 {reserve_seconds:.1f}s｜上传 {timings['product_upload_seconds']:.1f}s｜发布 {timings['catalog_publish_seconds']:.1f}s"
                        f"｜清理 {timings['cleanup_seconds']:.1f}s｜本轮用时 {timings['time_total_seconds']:.1f}s")
                    print(json.dumps({'lead':lead,'status':'verified','products':len(files),'bytes':one['product_bytes'],'work_bytes_after_cleanup':directory_bytes(work)}),flush=True)
                except (StageTimeout,StageFailure) as error:
                    # 单个时次两次都没成：先记下来，整批跑完再统一重试一次，绝不拖死整片。
                    progress.stage('本次处理失败，清理临时文件',lead)
                    report['current_lead']=None;save()
                    shutil.rmtree(current,ignore_errors=True)
                    return str(error)
                except Exception as error:
                    if not transient_storage_error(error):
                        progress.stage('本次处理失败，停止执行',lead)
                        report['current_lead']=None;save()
                        raise
                    # 存储服务临时故障：已上传的对象按内容寻址保留，整批末尾统一重试该时次。
                    progress.stage('本次处理失败，清理临时文件',lead)
                    report['current_lead']=None;save()
                    shutil.rmtree(current,ignore_errors=True)
                    return '存储服务暂时不可用：'+public_error(error,args.mode)
                return None
            failed_seconds={}
            for item in plan:
                if time.monotonic()-started>5*3600:raise SafetyStop('整批任务接近时间上限')
                if heartbeat is not None and heartbeat.lost:raise SafetyStop('写入租约已被其他任务接管，本进程停止上传')
                attempt_start=time.monotonic()
                reason=process(item)
                if reason is None:continue
                failed_seconds[item['lead']]=time.monotonic()-attempt_start
                failures.append({'lead':item['lead'],'reason':reason});report['failures']=failures;save()
                if len(failures)>MAX_SKIPS:raise SafetyStop(f'连续时次失败过多（{len(failures)} 个），停止本片')
                print(json.dumps({'lead':item['lead'],'status':'skipped','reason':reason},ensure_ascii=False),flush=True)
            if failures:
                # 收尾重试：同一进程内再跑一遍失败的时次，通常网络与内存已恢复；预算见底就不试。
                def retry(item):
                    # 只累计该时次实际处理的两段时间，排除中间其他时次的耗时。
                    lead=item['lead']
                    first=failed_seconds[lead]
                    retry_start=time.monotonic()
                    reason=process(item)
                    elapsed=time.monotonic()-retry_start
                    result='补跑成功' if reason is None else '补跑失败'
                    progress.stage(f'{result}｜首次 {first:.1f}s｜补跑 {elapsed:.1f}s｜累计 {first+elapsed:.1f}s',lead)
                    return reason
                recovered=retry_skipped(failures,plan,retry,started,
                    keep_going=(lambda: not heartbeat.lost) if heartbeat is not None else None)
                if recovered:report['times'].sort(key=lambda t:t['lead'])
                report['failures']=failures;save()
            if len(report['times'])+len(failures)!=len(plan):raise ValueError('整批时次未全部完成')
            complete=not failures
            progress.stage('汇总时效')
            if not complete:
                # 有跳过的时次：本轮不写完成索引，插件按已发布的时次数显示，下一轮从这里续做。
                print(json.dumps({'status':'incomplete','run_id':run_id,'completed':len(report['times']),
                    'skipped':[row['lead'] for row in failures],'total':len(plan)},ensure_ascii=False),flush=True)
            if publisher:
                times=list(report['times']);expected=[t['lead'] for t in plan]
                if shard:
                    shared=publisher.store.read_json(prefix+'available.json')
                    if not shared or shared.get('run_id')!=run_id:raise SafetyStop('当前可用时次目录已切换起报')
                    publisher.available=shared
                    covered={row['lead'] for row in publisher.available['times']}
                    if shared.get('complete'):
                        times=None
                    elif covered!=set(FULL_LEADS):
                        # 其他分片还没写完，本轮先不写完整批次索引，等最后一片收尾。
                        print(json.dumps({'shard':args.shard,'status':'waiting_other_shards','covered':len(covered),'total':len(FULL_LEADS)}),flush=True)
                        times=None;expected=FULL_LEADS
                    else:
                        times=[{'lead':row['lead'],'valid':row['valid'],'product_bytes':row['product_bytes']} for row in publisher.available['times']]
                        expected=FULL_LEADS
                if times and not complete:
                    # 有跳过的时次：本轮不写完成索引，插件按已发布的时次数显示，下一轮从这里续做。
                    print(json.dumps({'status':'incomplete','run_id':run_id,'completed':len(report['times']),
                        'skipped':[row['lead'] for row in failures],'total':len(plan)}),flush=True)
                    times=None
                if times:
                    print(json.dumps({'status':'finishing','run_id':run_id,'times':len(times)},ensure_ascii=False),flush=True)
                    manifest={'run_id':run_id,'run':report['run'],'processing_sha256':fingerprint,'status':'complete',
                        'profile':args.profile,'times':[{'lead':t['lead'],'valid':t['valid'],'product_bytes':t['product_bytes']} for t in times],
                        'product_bytes':sum(t['product_bytes'] for t in times),'model':model,'attribution':f"Open-Meteo / {'ECMWF' if model=='IFS' else 'NOAA'}, CC BY 4.0"}
                    publisher.finish_run(manifest,expected)
                report['store']={'observed_peak_bytes':publisher.peak_bytes,'final_tracked_bytes':publisher.current_bytes,
                    'batch_count':len(publisher.batches),'application_requests':publisher.store.requests,
                    'note':'application_requests 统计 SDK 调用；A 类普通调用最多两次请求，控制清单更新最多六次条件写入。'}
            report['status']='complete' if complete else 'incomplete'
            skipped=('｜跳过：'+','.join(f"F{row['lead']:03d}" for row in failures)) if failures else ''
            step_summary(['### 制图完成' if complete else '### 制图部分完成','',f"- 模式：{model}｜起报：{report['run']}",
                f"- {progress.counts()}｜成品字节：{sum(t['product_bytes'] for t in report['times'])}{skipped}"])
    except Exception as error:
        report['status']='safety_stop' if isinstance(error,SafetyStop) else 'failed'
        # SDK 错误可能包含账户信息；公开日志只保留错误类型与错误码，详细响应不打印。
        detail=stop_detail(error,args.mode);STOP_DETAIL['detail']=detail;STOP_DETAIL['mode']=args.mode
        report['error']=detail
        step_summary(['### 制图停止','',f"- 原因：{detail}",f"- 状态：{report['status']}",f"- 已完成时次：{len(report.get('times',[]))}"]
            +[f"- 位置：{row}" for row in error_frames(error)])
        raise
    finally:
        release_error=None
        failing=sys.exc_info()[0] is not None
        if heartbeat is not None:heartbeat.stop()
        if lease is not None:
            try:release_lease(store,lease,shard)
            except Exception as error:
                release_error=error
        report['disk']=monitor.metrics();report['elapsed_seconds']=time.monotonic()-started;save()
        lock.close()
        if release_error is not None:
            # 租约自带 30 分钟有效期，临时故障不再把已完成的批次判红；
            # 主体已经在抛异常时也只记一笔，避免把真正的失败原因盖掉。
            if transient_storage_error(release_error) or failing:
                report['lease_release_error']=type(release_error).__name__
                print(json.dumps({'status':'lease_release_deferred','reason':public_error(release_error,args.mode)}),file=sys.stderr,flush=True)
            else:
                report['status']='safety_stop';report['lease_release_error']=type(release_error).__name__
                raise SafetyStop('写入租约未正常释放；停止后续生产并保留资料') from release_error

def model_store(model,prefix):
    accounts=[os.environ.get(name+'_R2_ACCOUNT_ID','') for name in ('IFS','GFS')]
    if not all(re.fullmatch('[a-f0-9]{32}',v) for v in accounts) or accounts[0]==accounts[1]:
        raise SafetyStop('需要两个不同的R2账户，仅向所选模式的桶发布')
    credentials={key:os.environ.get(model+'_R2_'+suffix,'') for key,suffix in (
        ('R2_ACCOUNT_ID','ACCOUNT_ID'),('AWS_ACCESS_KEY_ID','ACCESS_KEY_ID'),('AWS_SECRET_ACCESS_KEY','SECRET_ACCESS_KEY'))}
    return R2Store(os.environ.get(model+'_R2_BUCKET',''),prefix=prefix,credentials=credentials)

# 只有真正决定瓦片字节的文件才进源指纹：run_id 由指纹派生，而客户端缓存键含 run_id，
# 所以把「租约/清理/摘要」这类基础设施代码也算进来，会让一次无关提交把所有人的本地缓存作废。
TILE_SOURCES=[('src',None),('scripts',{'extract.py','model_sources.py','regrid.mjs','render.mjs','render-pool.mjs','clean_source.py','clean_tiles.py','pack_one.py'})]

def source_fingerprint():
    digest=hashlib.sha256()
    for folder,names in TILE_SOURCES:
        for path in sorted((ROOT/folder).iterdir()):
            if not path.is_file():continue
            if names is not None and path.name not in names:continue
            if names is None and path.suffix not in {'.mjs','.py'}:continue
            digest.update(path.name.encode()+b'\0'+path.read_bytes())
    return digest.hexdigest()

def wait_for_prepare(store,prefix,run_id,timeout=180,interval=5):
    """分片等到准备 job 写好标记再上传；超时即停止，绝不自作主张清理旧批。"""
    key=prefix+f'runs/{run_id}/progress-p0.json'
    deadline=time.monotonic()+timeout
    while store.read_json(key) is None:
        if time.monotonic()>deadline:raise SafetyStop('批次准备未完成，分片拒绝开始上传')
        time.sleep(interval)
    return key

LEASE_SECONDS=1800
LEASE_RENEW_SECONDS=600
# 分片几乎同时启动，先到者正常持锁；后来者短暂等一会儿，而不是立刻判失败。
LEASE_WAIT_SECONDS=90
LEASE_RETRY_SECONDS=10

LOCK_NAME='writer-lock.json'
LOCK_SHARDS=16

def lease_key(shard=None):
    """每片一把写入租约：同一轮的多片可以并行，不同轮之间仍然互斥。"""
    return PREFIX+(f'writer-lock-p{shard[0]}.json' if shard else LOCK_NAME)

def lease_keys():
    """所有可能存在的写入租约键，供「是否有任务正在写」的判定使用。"""
    return [PREFIX+LOCK_NAME]+[PREFIX+f'writer-lock-p{index}.json' for index in range(LOCK_SHARDS)]

def active_leases(store,now=None):
    """所有仍在有效期内的写入租约（键, 内容）。"""
    moment=time.time() if now is None else now
    return [(key,lock) for key in lease_keys()
        if (lock:=store.read_json(key)) and lock.get('expires',0)>moment]

def active_lease(store,now=None):
    """返回仍在有效期内的写入租约（键, 内容）；全部过期则返回 None。"""
    leases=active_leases(store,now)
    return leases[0] if leases else None

def foreign_leases(store,token,now=None):
    """排除自己持有的租约后，还在有效期内的其他写入者。"""
    return [lock for _,lock in active_leases(store,now) if lock.get('token')!=token]

class LeaseHeartbeat:
    """把租约改成短 TTL + 心跳：进程被取消后最多 LEASE_SECONDS 就自动失效，不会再空锁七小时。"""
    def __init__(self,store,token,prefix=PREFIX,seconds=LEASE_SECONDS,renew=LEASE_RENEW_SECONDS,key=None):
        self.store=store;self.token=token;self.prefix=prefix;self.seconds=seconds;self.renew=renew
        self.key=key or prefix+LOCK_NAME
        self.lost=False;self.beats=0;self.errors=0;self._stop=threading.Event();self._thread=None
    def beat(self):
        if self._stop.is_set():
            return False
        try:
            lock=self.store.read_json(self.key)
            if not lock or lock.get('token')!=self.token:
                self.lost=True;return False
            if self._stop.is_set():
                return False
            self.store.put(self.key,encoded({'token':self.token,'expires':time.time()+self.seconds}))
        except Exception as error:
            # 临时性存储故障不该让心跳线程退出；连续三次都续不上（约 30 分钟）等同租约已失效。
            if not transient_storage_error(error):raise
            self.errors+=1
            if self.errors>=3:self.lost=True;return False
            return True
        self.errors=0;self.beats+=1;return True
    def _loop(self):
        while not self._stop.wait(self.renew):
            if not self.beat():return
    def start(self):
        self._thread=threading.Thread(target=self._loop,daemon=True,name='lease-heartbeat');self._thread.start();return self
    def stop(self):
        self._stop.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=15)

def acquire_lease(store,shard=None):
    """排他租约：TTL 由心跳续期（默认 30 分钟，每 10 分钟一次），进程被取消也不会长时间占锁。"""
    import uuid
    token=uuid.uuid4().hex;payload={'token':token,'expires':time.time()+LEASE_SECONDS}
    key=lease_key(shard)
    if isinstance(store,LocalStore):
        import fcntl
        stream=(store.root/(f'.writer-p{shard[0]}.lock' if shard else '.writer.lock')).open('w')
        try:fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            stream.close();raise SafetyStop('已有生产任务持有写入锁')
        return stream
    from botocore.exceptions import ClientError
    try:
        store.requests['get']+=1;response=store.read_client.get_object(Bucket=store.bucket,Key=key)
        with response['Body'] as body:previous=json.loads(body.read())
        if previous['expires']>time.time():raise SafetyStop('已有生产任务持有未到期写入租约')
        condition={'IfMatch':response['ETag']}
    except ClientError as error:
        if error.response['Error']['Code'] not in ('NoSuchKey','404'):raise
        condition={'IfNoneMatch':'*'}
    try:
        store.requests['put']+=1
        store.client.put_object(Bucket=store.bucket,Key=key,Body=encoded(payload),ContentType='application/json',**condition)
    except ClientError as error:
        raise SafetyStop('未能独占生产租约，禁止并发上传') from error
    return token

def acquire_lease_wait(store,shard=None,wait_seconds=None):
    """抢不到写入租约时短暂重试：同一模型的 4 个分片同时启动属于正常竞争，不该直接失败。
    只有租约冲突才重试，其他 SafetyStop（容量不足、时间上限等）立刻抛出。"""
    wait=LEASE_WAIT_SECONDS if wait_seconds is None else wait_seconds
    deadline=time.monotonic()+max(0,float(wait));announced=False
    while True:
        try:
            return acquire_lease(store,shard)
        except SafetyStop as error:
            text=str(error)
            if not any(word in text for word in ('租约','写入锁')) or time.monotonic()>=deadline:
                raise
            if not announced:
                print(f'写入租约被占用，最多等待 {int(max(0,float(wait)))} 秒：{text}',flush=True);announced=True
            time.sleep(min(LEASE_RETRY_SECONDS,max(0.5,deadline-time.monotonic())))

def release_lease(store,lease,shard=None,attempts=3):
    if isinstance(store,LocalStore):lease.close();return
    key=lease_key(shard)
    for attempt in range(1,attempts+1):
        try:
            current=store.read_json(key)
            if not current or current.get('token')!=lease or current.get('expires',0)<=time.time():
                raise SafetyStop('写入租约归属或有效期异常')
            store.delete([key]);return
        except Exception as error:
            if attempt==attempts or not transient_storage_error(error):raise
            time.sleep(2*attempt)

if __name__=='__main__':
    try:main()
    except Exception as error:
        # 详细公开错误已由报告脱敏；不把 SDK 响应和环境变量直接输出。
        mode=STOP_DETAIL.get('mode','r2')
        detail=STOP_DETAIL.get('detail','') or stop_detail(error,mode)
        print(f'任务停止：{type(error).__name__}'+(f'：{detail}' if detail and detail!=type(error).__name__ else ''),file=sys.stderr)
        for row in error_frames(error):print(f'  | {row}',file=sys.stderr)
        sys.exit(2)
