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
typedef struct {const void *records;int count;bool *proven;} OwnAbortWindow;
typedef struct {void *outcomes;uint64 end,selected_base,local_window_start,checkpointed_hot_plsn,
 checkpointed_hot_lsn,checkpointed_hot_writer;uint32 checkpointed_hot_xid;OwnAbortWindow *own;} ImageProof;
typedef uint64 GlobalTransactionId;
typedef struct {uint64 start_ts,commit_ts;uint32 status,parent_xid;} EnhancedClogSlot;
static EnhancedClogSlot global_slot;
static uint64 global_writer=123;
static bool EnhancedClogReadDurableSlot(uint64 gx,EnhancedClogSlot *slot){*slot=global_slot;return gx==global_writer;}
#define PARTWAL_FLAG_MARKER 2
#define RM_XACT_ID 1
typedef struct {uint8 info;uint32 data_len;uint64 gxid,partition_lsn,orig_lsn;uint8 flags,rmid;} PartWALRecord;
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
#define BKPBLOCK_WILL_INIT 64
#define XLOG_HEAP_INIT_PAGE 128
#define FirstOffsetNumber 1
#define OffsetNumberIsValid(off) ((off)!=0)
typedef struct {uint32 old_xmax;uint16_t old_offnum;uint8 old_infobits_set,flags;
                uint32 new_xmax;uint16_t new_offnum;} xl_heap_update;
#define SizeOfHeapUpdate (offsetof(xl_heap_update,new_offnum)+sizeof(uint16_t))
typedef struct {bool in_use,has_image,apply_image;int forknum;bool has_data;uint8 flags;uint32 blkno,rlocator;Size size;char body[32];} Block;
typedef Block DecodedBkpBlock;
typedef struct {int max_block_id;Block blocks[3];Size len;char data[32];} Decoded;
typedef struct {Decoded *record;} XLogReaderState;
#define XLogRecGetDataLen(r) ((r)->record->len)
#define XLogRecGetData(r) ((r)->record->data)
#define XLOG_BTREE_NEWROOT 160
#define BTREE_METAPAGE 0
#define BTREE_VERSION 4
#define RelFileLocatorEquals(a,b) ((a)==(b))
typedef struct {uint32 rootblk,level;} xl_btree_newroot;
typedef struct {uint32 version,root,level,fastroot,fastlevel,last_cleanup_num_delpages;bool allequalimage;} xl_btree_metadata;
static char *XLogRecGetBlockData(XLogReaderState *r,int id,Size *size){
 *size=r->record->blocks[id].size;
 return r->record->blocks[id].has_data?r->record->blocks[id].body:NULL;
}
#define PARTWAL_ABORT_METADATA_LIMIT 4096
typedef struct {uint32 version,count;} PartWALCtrlAbortMetadata;
typedef struct {uint32 sxid,reserved;uint64 start_ts;} PartWALAbortMetadataEntry;
#define DTX_ABORT 4
typedef struct {uint64 dtxid;int64 coord_gsid;uint64 commit_ts;uint32 verdict,nparticipants;} DtxRecordPayload;
#define DtxPayloadSize(n) (sizeof(DtxRecordPayload)+sizeof(int64)*(size_t)(n))
static bool DtxRecordKindIsValid(int kind){return kind>=1&&kind<=6;}
'''+fn('image_prior_abort_metadata_valid')+'\n'+fn('image_dtx_valid')+'\n'+fn('image_checkpointed_abort')+'\n'+fn('image_marker')+'\n'+fn('image_supported_shape')+'\n'+fn('image_initial_root')+r'''
static struct {TxnMarkerPayload m;uint32 sxid;} mark;
static PartWALRecord h;
static ImageProof proof={.end=100,.selected_base=90};
static void initial(void){memset(&entry,0,sizeof(entry));entry.xid=65536;mark=(typeof(mark)){{77,0,0,5},65536};h=(PartWALRecord){.info=16,.data_len=28,.gxid=123,.partition_lsn=101};}
#define REJECT(expr) do {if(!setjmp(trap)){expr;assert(!"invalid evidence accepted");}}while(0)
int main(void){
 struct {PartWALCtrlAbortMetadata p;PartWALAbortMetadataEntry e[2];} repair={{1,2},{{3,0,90},{4,0,91}}};
 PartWALRecord repair_header={.info=10,.data_len=sizeof(repair),.partition_lsn=782};
 assert(image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,700));
 repair.e[1].sxid=3;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.e[1].sxid=4;repair.e[0].reserved=1;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.e[0].reserved=0;repair.e[0].start_ts=0;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.e[0].start_ts=90;repair.p.count=4097;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));
 repair.p.count=2;repair_header.data_len=7;assert(!image_prior_abort_metadata_valid(&repair_header,&repair.p,838));

 DtxRecordPayload old_abort={81925,0,0,0,0};
 PartWALRecord old_header={.info=4,.data_len=32,.partition_lsn=740};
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

 /* Checkpoint already includes P100 HOT and P101 plain ABORT. */
 initial();proof.local_window_start=102;proof.checkpointed_hot_plsn=100;
 proof.checkpointed_hot_writer=123;proof.checkpointed_hot_lsn=7000;proof.checkpointed_hot_xid=entry.xid;
 h.orig_lsn=7000;h.info=32;h.flags=2;h.rmid=1;
 entry.actual=(ShardClogSlot){0,77,0,3,0};global_slot=(EnhancedClogSlot){77,0,3,0};
 #define REFUSE_UNPROVED(expr,undo) do {expr;REJECT(image_marker(&proof,&h,&mark.m));undo;} while(0)
 REFUSE_UNPROVED(proof.local_window_start=101,proof.local_window_start=102);
 REFUSE_UNPROVED(proof.checkpointed_hot_plsn=99,proof.checkpointed_hot_plsn=100);
 REFUSE_UNPROVED(h.orig_lsn=7010,h.orig_lsn=7000);
 REFUSE_UNPROVED(proof.checkpointed_hot_writer=111,proof.checkpointed_hot_writer=123);
 REFUSE_UNPROVED(proof.checkpointed_hot_xid++,proof.checkpointed_hot_xid--);
 REFUSE_UNPROVED(h.info=0,h.info=32);
 REFUSE_UNPROVED(entry.actual.global_xid=123,entry.actual.global_xid=0);
 REFUSE_UNPROVED(entry.actual.status=0,entry.actual.status=3);
 REFUSE_UNPROVED(global_slot.status=1,global_slot.status=3);
 REFUSE_UNPROVED(global_slot.start_ts=1,global_slot.start_ts=77);
 REFUSE_UNPROVED(global_slot.parent_xid=2,global_slot.parent_xid=0);
 REFUSE_UNPROVED(global_slot.commit_ts=10,global_slot.commit_ts=0);
 REFUSE_UNPROVED(entry.known=true;entry.expected.status=2,entry.known=false);
 image_marker(&proof,&h,&mark.m);assert(entry.known&&!entry.prepared_writer&&entry.expected.status==3);
 assert(!memcmp(&entry.expected,&entry.actual,sizeof(entry.actual)));
 /* Node 4, group 102008. The production image reads this old marker again
  * when certifying P111 onwards. Both the physical writer and shard XID matter. */
 struct {TxnMarkerPayload m;uint32 sxid,allocator;} original={{21,0,0,7},8194,8195};
 initial();entry.xid=8194;entry.actual=(ShardClogSlot){0,21,0,3,0};
 global_writer=281474976711664ULL;global_slot=(EnhancedClogSlot){21,0,3,0};
 h=(PartWALRecord){.info=32,.data_len=32,.gxid=global_writer,.partition_lsn=94,.orig_lsn=28627208,.flags=2,.rmid=1};
 proof=(ImageProof){.end=90,.selected_base=39,.local_window_start=111,.checkpointed_hot_plsn=93,
  .checkpointed_hot_writer=global_writer,.checkpointed_hot_lsn=h.orig_lsn,.checkpointed_hot_xid=8194};
 global_writer=1008;REJECT(image_marker(&proof,&h,&original.m));global_writer=h.gxid;
 image_marker(&proof,&h,&original.m);assert(entry.known&&entry.expected.status==TXN_ABORTED);
 /* Node 4, group 102009. A verified native HOT/ABORT pair in the current
  * window has no global transport slot. Its shard outcome must still match. */
 bool proven[15]={false};
 OwnAbortWindow own={.count=15,.proven=proven};
 entry.known=false;
 global_writer=123;
 h.partition_lsn=26;
 proof.selected_base=10;proof.local_window_start=12;proof.checkpointed_hot_plsn=25;
 proof.own=&own;
 REJECT(image_marker(&proof,&h,&original.m));
 proven[14]=true;
 own.count=14;REJECT(image_marker(&proof,&h,&original.m));own.count=15;
 proof.checkpointed_hot_xid++;REJECT(image_marker(&proof,&h,&original.m));proof.checkpointed_hot_xid--;
 h.orig_lsn++;REJECT(image_marker(&proof,&h,&original.m));h.orig_lsn--;
 entry.actual.start_ts++;REJECT(image_marker(&proof,&h,&original.m));entry.actual.start_ts--;
 image_marker(&proof,&h,&original.m);assert(entry.known&&entry.expected.status==TXN_ABORTED);
 global_writer=123;proof=(ImageProof){.end=100,.selected_base=90};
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
 d=(Decoded){.max_block_id=0,.len=SizeOfHeapInsert};
 d.blocks[0]=(Block){.in_use=true,.flags=BKPBLOCK_WILL_INIT,.has_data=true};
 record=(XLogRecord){RM_HEAP_ID,XLOG_HEAP_INIT_PAGE};
 xl_heap_insert ins={.offnum=1};memcpy(d.data,&ins,SizeOfHeapInsert);assert(image_supported_shape(&reader,&record));
 d.blocks[0].flags=0;assert(!image_supported_shape(&reader,&record));d.blocks[0].flags=BKPBLOCK_WILL_INIT;
 ins.offnum=2;memcpy(d.data,&ins,SizeOfHeapInsert);assert(!image_supported_shape(&reader,&record));
 d=(Decoded){.max_block_id=2,.len=sizeof(xl_btree_newroot)};
 d.blocks[0]=(Block){.in_use=true,.blkno=1,.rlocator=42,.flags=BKPBLOCK_WILL_INIT};
 d.blocks[2]=(Block){.in_use=true,.has_data=true,.size=sizeof(xl_btree_metadata),.rlocator=42,.flags=BKPBLOCK_WILL_INIT};
 xl_btree_newroot nr={.rootblk=1};xl_btree_metadata meta={.version=4,.root=1,.fastroot=1,.allequalimage=true};
 memcpy(d.data,&nr,sizeof(nr));memcpy(d.blocks[2].body,&meta,sizeof(meta));
 record=(XLogRecord){RM_BTREE_ID,XLOG_BTREE_NEWROOT};assert(image_initial_root(&reader,&record));
 nr.level=1;memcpy(d.data,&nr,sizeof(nr));assert(!image_initial_root(&reader,&record));nr.level=0;memcpy(d.data,&nr,sizeof(nr));
 d.blocks[1].in_use=true;assert(!image_initial_root(&reader,&record));d.blocks[1].in_use=false;
 d.blocks[2].rlocator++;assert(!image_initial_root(&reader,&record));d.blocks[2].rlocator--;
 d.blocks[2].has_image=true;assert(!image_initial_root(&reader,&record));d.blocks[2].has_image=false;
 d.blocks[2].size--;assert(!image_initial_root(&reader,&record));d.blocks[2].size++;
 d.blocks[2].body[offsetof(xl_btree_metadata,allequalimage)]=2;assert(!image_initial_root(&reader,&record));
 meta.fastroot=2;memcpy(d.blocks[2].body,&meta,sizeof(meta));assert(!image_initial_root(&reader,&record));
 record=(XLogRecord){RM_XLOG_ID,XLOG_FPI};assert(image_supported_shape(&reader,&record));
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=gnu11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
print('PASS production post-image classifier and original-writer terminal state boundaries')
