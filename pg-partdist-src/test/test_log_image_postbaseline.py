"""Exercise actual C post-image and marker classifiers. Boundary shims only;
canonical coordinator lookup and real page bytes are covered by the cluster test.
"""
from pathlib import Path
import re,subprocess,tempfile
source=(Path(__file__).resolve().parents[1]/'src/replay/replica_log_image.c').read_text()
def fn(name):
 m=re.search(r'static (?:void|bool)\s+'+name+r'\(.*?\n\}',source,re.S)
 assert m,name
 return m.group()
code=r'''
#include <assert.h>
#include <stdint.h>
#include <stddef.h>
#include <string.h>
#include <stdbool.h>
#include <setjmp.h>
typedef uint64_t uint64;
typedef int64_t int64;
typedef uint32_t uint32;
typedef uint8_t uint8;
typedef uint32 TransactionId;
typedef size_t Size;
#define MaxAllocSize (1<<28)
#define ERROR 1
static jmp_buf trap;
static void fail(void){longjmp(trap,1);}
#define elog(...) fail()
#define ereport(...) fail()
#define HASH_FIND 1
#define InvalidTransactionId 0
#define TransactionIdIsNormal(x) ((x)>=3)
#define XLOG_XACT_OPMASK 112
#define XLOG_XACT_COMMIT 0
#define XLOG_XACT_PREPARE 16
#define XLOG_XACT_ABORT 32
#define TXN_RUNNING 0
#define TXN_COMMITTED 2
#define TXN_ABORTED 3
#define PARTWAL_MARKER_HAS_SHARD_XID 1
#define PARTWAL_MARKER_STS_IS_TSO 4
#define PARTWAL_MARKER_CTS_IS_TSO 8
#define PARTWAL_MARKER_KNOWN_FLAGS 15
#define TxnMarkerPayloadSizeEx(n,f) (sizeof(TxnMarkerPayload)+4*(size_t)(n)+4*!!((f)&1)+4*!!((f)&2))
#define TxnMarkerShardXidPtr(m) ((uint32 *)((char *)(m)+sizeof(TxnMarkerPayload)+4*(m)->nsubxacts))
typedef struct {uint64 start_ts,commit_ts;uint32 nsubxacts,flags;} TxnMarkerPayload;
typedef struct {uint64 global_xid,start_ts,commit_ts;uint32 status,parent_xid;} ShardClogSlot;
typedef struct {TransactionId xid;bool known;ShardClogSlot actual,expected;uint64 prepared_writer,prepared_sts;bool terminal_verified,unresolved_terminal;} ImageOutcome;
typedef struct {void *outcomes;uint64 end,selected_base;} ImageProof;
typedef struct {uint8 info;uint32 data_len;uint64 gxid,partition_lsn;} PartWALRecord;
#define PartWALRecordGxid(h) ((h)->gxid)
static ImageOutcome entry;
static void *hash_search(void *h,void *key,int mode,void *unused){(void)h;(void)mode;(void)unused;return *(uint32 *)key==entry.xid?&entry:NULL;}
#define XLR_INFO_MASK 15
#define RM_XLOG_ID 0
#define RM_HEAP_ID 10
#define RM_BTREE_ID 11
#define MAIN_FORKNUM 0
#define XLOG_FPI 176
#define XLOG_FPI_FOR_HINT 160
#define XLOG_HEAP_INSERT 0
#define XLOG_BTREE_INSERT_LEAF 0
#define XLH_INSERT_ON_TOAST_RELATION 16
#define XLH_INSERT_SHARD_XID 128
typedef struct {uint16_t offnum;uint8 flags;} xl_heap_insert;
#define SizeOfHeapInsert 3
#define SizeOfBtreeInsert 2
typedef struct {uint8 xl_rmid,xl_info;} XLogRecord;
#define XLOG_HEAP_HOT_UPDATE 64
#define XLH_UPDATE_PREFIX_FROM_OLD 32
#define XLH_UPDATE_SUFFIX_FROM_OLD 64
#define XLH_UPDATE_SHARD_XID 128
#define BKPBLOCK_WILL_INIT 128
#define OffsetNumberIsValid(off) ((off)!=0)
typedef struct {uint32 old_xmax;uint16_t old_offnum;uint8 old_infobits_set,flags;
                uint32 new_xmax;uint16_t new_offnum;} xl_heap_update;
#define SizeOfHeapUpdate (offsetof(xl_heap_update,new_offnum)+sizeof(uint16_t))
typedef struct {bool in_use,has_image,apply_image;int forknum;bool has_data;uint8 flags;} Block;
typedef Block DecodedBkpBlock;
typedef struct {int max_block_id;Block blocks[2];Size len;char data[32];} Decoded;
typedef struct {Decoded *record;} XLogReaderState;
#define XLogRecGetDataLen(r) ((r)->record->len)
#define XLogRecGetData(r) ((r)->record->data)
#define PARTWAL_ABORT_METADATA_LIMIT 4096
typedef struct {uint32 version,count;} PartWALCtrlAbortMetadata;
typedef struct {uint32 sxid,reserved;uint64 start_ts;} PartWALAbortMetadataEntry;
#define DTX_ABORT 4
typedef struct {uint64 dtxid;int64 coord_gsid;uint64 commit_ts;uint32 verdict,nparticipants;} DtxRecordPayload;
#define DtxPayloadSize(n) (sizeof(DtxRecordPayload)+sizeof(int64)*(size_t)(n))
static bool DtxRecordKindIsValid(int kind){return kind>=1&&kind<=6;}
'''+fn('image_prior_abort_metadata_valid')+'\n'+fn('image_dtx_valid')+'\n'+fn('image_marker')+'\n'+fn('image_supported_shape')+r'''
static struct {TxnMarkerPayload m;uint32 sxid;} mark;
static PartWALRecord h;
static ImageProof proof={NULL,100,90};
static void initial(void){memset(&entry,0,sizeof(entry));entry.xid=65536;mark=(typeof(mark)){{77,0,0,5},65536};h=(PartWALRecord){16,28,123,101};}
#define REJECT(expr) do {if(!setjmp(trap)){expr;assert(!"invalid evidence accepted");}}while(0)
int main(void){
 struct {PartWALCtrlAbortMetadata p;PartWALAbortMetadataEntry e[2];} repair={{1,2},{{3,0,90},{4,0,91}}};
 PartWALRecord repair_header={10,sizeof(repair),0,782};
 assert(image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,700));
 repair.e[1].sxid=3;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.e[1].sxid=4;repair.e[0].reserved=1;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.e[0].reserved=0;repair.e[0].start_ts=0;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.e[0].start_ts=90;repair.p.count=4097;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.p.count=2;repair_header.data_len=7;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));

 DtxRecordPayload old_abort={81925,0,0,0,0};
 PartWALRecord old_header={4,32,0,740};
 assert(image_dtx_valid(&old_header,&old_abort,838));
 assert(!image_dtx_valid(&old_header,&old_abort,700));
 old_header.info=1;assert(!image_dtx_valid(&old_header,&old_abort,838));
 old_header.info=4;old_header.gxid=9;assert(!image_dtx_valid(&old_header,&old_abort,838));
 old_header.gxid=0;old_abort.commit_ts=1;assert(!image_dtx_valid(&old_header,&old_abort,838));
 old_abort.commit_ts=0;old_abort.verdict=2;assert(!image_dtx_valid(&old_header,&old_abort,838));
 old_abort.verdict=0;old_abort.nparticipants=1;assert(!image_dtx_valid(&old_header,&old_abort,838));
 old_abort.nparticipants=0;old_abort.coord_gsid=-1;assert(!image_dtx_valid(&old_header,&old_abort,838));
 old_abort.coord_gsid=102012;assert(image_dtx_valid(&old_header,&old_abort,700));
 old_header.data_len=31;assert(!image_dtx_valid(&old_header,&old_abort,838));

 initial();image_marker(&proof,&h,&mark.m);assert(entry.known&&entry.prepared_writer==123&&entry.expected.status==0);
 h.info=0;h.gxid=999;mark.m.commit_ts=88;mark.m.flags|=8;image_marker(&proof,&h,&mark.m);assert(entry.unresolved_terminal&&!entry.terminal_verified);
 h.gxid=123;image_marker(&proof,&h,&mark.m);assert(!entry.unresolved_terminal&&entry.terminal_verified&&entry.expected.status==2&&entry.expected.commit_ts==88);
 h.gxid=999;image_marker(&proof,&h,&mark.m);assert(entry.unresolved_terminal);
 h.gxid=123;image_marker(&proof,&h,&mark.m);assert(!entry.unresolved_terminal);
 h.info=16;mark.m.commit_ts=0;image_marker(&proof,&h,&mark.m);assert(entry.expected.status==2); /* duplicate prepare cannot uncommit */
 h.gxid=124;REJECT(image_marker(&proof,&h,&mark.m));
 initial();h.partition_lsn=89;h.info=0;image_marker(&proof,&h,&mark.m);assert(!entry.known);
 initial();h.info=0;REJECT(image_marker(&proof,&h,&mark.m));
 initial();image_marker(&proof,&h,&mark.m);mark.sxid=0;h.info=0;image_marker(&proof,&h,&mark.m);assert(!entry.terminal_verified);
 initial();mark.sxid=1;REJECT(image_marker(&proof,&h,&mark.m));
 initial();mark.m.flags=1;REJECT(image_marker(&proof,&h,&mark.m));
 initial();h.data_len=27;REJECT(image_marker(&proof,&h,&mark.m));
 initial();image_marker(&proof,&h,&mark.m);h.info=32;image_marker(&proof,&h,&mark.m);assert(entry.expected.status==3&&!entry.expected.commit_ts);
 initial();image_marker(&proof,&h,&mark.m);h.info=0;image_marker(&proof,&h,&mark.m);assert(entry.unresolved_terminal); /* zero CTS is no decision */
 Decoded d={0};XLogReaderState reader={&d};XLogRecord record={RM_HEAP_ID,0};
 d.blocks[0]=(Block){.in_use=true,.has_image=true,.apply_image=true};d.len=7;d.data[2]=128;uint32 sxid=65536;memcpy(d.data+3,&sxid,4);
 assert(image_supported_shape(&reader,&record));
 d.data[2]=129;assert(!image_supported_shape(&reader,&record)); /* unlogged VM clear */
 d.data[2]=132;assert(!image_supported_shape(&reader,&record)); /* speculative */
 d.data[2]=128;d.len=8;assert(!image_supported_shape(&reader,&record));
 d.len=7;sxid=0;memcpy(d.data+3,&sxid,4);assert(!image_supported_shape(&reader,&record));
 d.len=3;d.data[2]=0;assert(image_supported_shape(&reader,&record));
 d.blocks[0].apply_image=false;assert(!image_supported_shape(&reader,&record));d.blocks[0].apply_image=true;
 record.xl_info=32;assert(!image_supported_shape(&reader,&record));record.xl_info=0;
 xl_heap_update update={.old_offnum=1,.new_offnum=2,.flags=XLH_UPDATE_PREFIX_FROM_OLD};
 record.xl_info=XLOG_HEAP_HOT_UPDATE;d.len=SizeOfHeapUpdate;memcpy(d.data,&update,d.len);
 assert(image_supported_shape(&reader,&record)); /* full APPLY image */
 d.blocks[0].has_image=false;d.blocks[0].apply_image=false;
 assert(!image_supported_shape(&reader,&record)); /* missing both data and image */
 d.blocks[0].has_data=true;assert(image_supported_shape(&reader,&record));
 d.blocks[0].flags=BKPBLOCK_WILL_INIT;assert(!image_supported_shape(&reader,&record));d.blocks[0].flags=0;
 update.flags|=1;memcpy(d.data,&update,d.len);assert(!image_supported_shape(&reader,&record)); /* VM */
 update.flags=XLH_UPDATE_SHARD_XID;memcpy(d.data,&update,d.len);
 assert(!image_supported_shape(&reader,&record)); /* missing xid */
 sxid=3;memcpy(d.data+d.len,&sxid,sizeof(sxid));d.len+=sizeof(sxid);assert(image_supported_shape(&reader,&record));
 d.blocks[0]=(Block){.in_use=true,.has_image=true,.apply_image=true};record.xl_info=0;
 record.xl_rmid=RM_BTREE_ID;d.len=2;assert(image_supported_shape(&reader,&record));
 d.max_block_id=1;assert(!image_supported_shape(&reader,&record));d.max_block_id=0;
 d.blocks[0].forknum=1;assert(!image_supported_shape(&reader,&record));
 record=(XLogRecord){RM_XLOG_ID,XLOG_FPI};assert(image_supported_shape(&reader,&record));
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=gnu11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
print('PASS production post-image classifier and original-writer terminal state boundaries')
