
#include <assert.h>
#include "kernel_cc.h"
#include "kernel_proc.h"
#include "kernel_streams.h"


/* 
 The process table and related system calls:
 - Exec
 - Exit
 - WaitPid
 - GetPid
 - GetPPid

 */



void initialize_PTCB(PTCB* ptcb)
{
  
  ptcb->argl = 0;
  ptcb->args = NULL;
  ptcb->exited = 0;
  ptcb->detached = 0;
  ptcb->tcb = NULL;
  ptcb->task = NULL;
  ptcb->exit_cv = COND_INIT;
  ptcb->refcount = 0;
  ptcb->exitval = 0;

  rlnode_init(& ptcb->ptcb_list_node, ptcb);

}

PTCB* acquire_PTCB()
{
  PTCB* ptcb = (PTCB*)xmalloc(sizeof(PTCB));

  return ptcb;
}

void start_process_thread()
{
  int exitval;

  Task call =  cur_thread()->ptcb->task;
  int argl = cur_thread()->ptcb->argl;
  void* args = cur_thread()->ptcb->args;

  exitval = call(argl, args);
  ThreadExit(exitval);
}

/* The process table */
PCB PT[MAX_PROC];
unsigned int process_count;

PCB* get_pcb(Pid_t pid)
{
  return PT[pid].pstate==FREE ? NULL : &PT[pid];
}

Pid_t get_pid(PCB* pcb)
{
  return pcb==NULL ? NOPROC : pcb-PT;
}

/* Initialize a PCB */
static inline void initialize_PCB(PCB* pcb)
{
  pcb->pstate = FREE;
  pcb->argl = 0;
  pcb->args = NULL;

  for(int i=0;i<MAX_FILEID;i++)
    pcb->FIDT[i] = NULL;

  rlnode_init(& pcb->children_list, NULL);
  rlnode_init(& pcb->exited_list, NULL);
  rlnode_init(& pcb->children_node, pcb);
  rlnode_init(& pcb->exited_node, pcb);
  //our
  rlnode_init(& pcb->ptcb_list, NULL);
  //end
  pcb->child_exit = COND_INIT;
  pcb->thread_count=0;
}


static PCB* pcb_freelist;

void initialize_processes()
{
  /* initialize the PCBs */
  for(Pid_t p=0; p<MAX_PROC; p++) {
    initialize_PCB(&PT[p]);
  }

  /* use the parent field to build a free list */
  PCB* pcbiter;
  pcb_freelist = NULL;
  for(pcbiter = PT+MAX_PROC; pcbiter!=PT; ) {
    --pcbiter;
    pcbiter->parent = pcb_freelist;
    pcb_freelist = pcbiter;
  }

  process_count = 0;

  /* Execute a null "idle" process */
  if(Exec(NULL,0,NULL)!=0)
    FATAL("The scheduler process does not have pid==0");
}


/*
  Must be called with kernel_mutex held
*/
PCB* acquire_PCB()
{
  PCB* pcb = NULL;

  if(pcb_freelist != NULL) {
    pcb = pcb_freelist;
    pcb->pstate = ALIVE;
    pcb_freelist = pcb_freelist->parent;
    process_count++;
  }

  return pcb;
}

/*
  Must be called with kernel_mutex held
*/
void release_PCB(PCB* pcb)
{
  pcb->pstate = FREE;
  pcb->parent = pcb_freelist;
  pcb_freelist = pcb;
  process_count--;
}


/*
 *
 * Process creation
 *
 */

/*
	This function is provided as an argument to spawn,
	to execute the main thread of a process.
*/
void start_main_thread()
{
  int exitval;

  Task call =  CURPROC->main_task;
  int argl = CURPROC->argl;
  void* args = CURPROC->args;

  exitval = call(argl,args);
  Exit(exitval);
}


/*
	System call to create a new process.
 */
Pid_t sys_Exec(Task call, int argl, void* args)
{
  PCB *curproc, *newproc;

  /* The new process PCB */
  newproc = acquire_PCB();

  if(newproc == NULL) goto finish;  /* We have run out of PIDs! */

  if(get_pid(newproc)<=1) {
    /* Processes with pid<=1 (the scheduler and the init process) 
       are parentless and are treated specially. */
    newproc->parent = NULL;
  }
  else
  {
    /* Inherit parent */
    curproc = CURPROC;

    /* Add new process to the parent's child list */
    newproc->parent = curproc;
    rlist_push_front(& curproc->children_list, & newproc->children_node);

    /* Inherit file streams from parent */
    for(int i=0; i<MAX_FILEID; i++) {
       newproc->FIDT[i] = curproc->FIDT[i];
       if(newproc->FIDT[i])
          FCB_incref(newproc->FIDT[i]);
    }
  }


  /* Set the main thread's function */
  newproc->main_task = call;

  /* Copy the arguments to new storage, owned by the new process */
  newproc->argl = argl;
  if(args!=NULL) {
    newproc->args = malloc(argl);
    memcpy(newproc->args, args, argl);
  }
  else
    newproc->args=NULL;

  /* 
    Create and wake up the thread for the main function. This must be the last thing
    we do, because once we wakeup the new thread it may run! so we need to have finished
    the initialization of the PCB.
   */
  if(call != NULL) {


    //PTCB* curthreadproc = acquire_PTCB();
    //initialize_PTCB(curthreadproc);

  PTCB* ptcb = (PTCB*)xmalloc(sizeof(PTCB));

 
  ptcb->exited = 0;
  ptcb->detached = 0;
  ptcb->exit_cv = COND_INIT;
  ptcb->refcount = 0;
  ptcb->exitval = 0;

    rlnode_init(& ptcb->ptcb_list_node, ptcb);


    newproc->main_thread = spawn_thread(newproc,ptcb, start_main_thread);
    //ptcb->tcb = newproc->main_thread;
    //ptcb->tcb->ptcb = ptcb;

    ptcb->argl = newproc->argl;
    ptcb->args = newproc->args;
    ptcb->task = newproc->main_task;
    

    rlnode_init(&newproc->ptcb_list, NULL);
    rlist_push_back(&newproc->ptcb_list, &ptcb->ptcb_list_node);
    newproc->thread_count++;
    
    

    wakeup(newproc->main_thread);
  }


finish:
  return get_pid(newproc);
}






/* System call */
Pid_t sys_GetPid()
{
  return get_pid(CURPROC);
}


Pid_t sys_GetPPid()
{
  return get_pid(CURPROC->parent);
}


static void cleanup_zombie(PCB* pcb, int* status)
{
  if(status != NULL)
    *status = pcb->exitval;

  rlist_remove(& pcb->children_node);
  rlist_remove(& pcb->exited_node);

  release_PCB(pcb);
}


static Pid_t wait_for_specific_child(Pid_t cpid, int* status)
{

  /* Legality checks */
  if((cpid<0) || (cpid>=MAX_PROC)) {
    cpid = NOPROC;
    goto finish;
  }

  PCB* parent = CURPROC;
  PCB* child = get_pcb(cpid);
  if( child == NULL || child->parent != parent)
  {
    cpid = NOPROC;
    goto finish;
  }

  /* Ok, child is a legal child of mine. Wait for it to exit. */
  while(child->pstate == ALIVE)
    kernel_wait(& parent->child_exit, SCHED_USER);
  
  cleanup_zombie(child, status);
  
finish:
  return cpid;
}


static Pid_t wait_for_any_child(int* status)
{
  Pid_t cpid;

  PCB* parent = CURPROC;

  /* Make sure I have children! */
  int no_children, has_exited;
  while(1) {
    no_children = is_rlist_empty(& parent->children_list);
    if( no_children ) break;

    has_exited = ! is_rlist_empty(& parent->exited_list);
    if( has_exited ) break;

    kernel_wait(& parent->child_exit, SCHED_USER);    
  }

  if(no_children)
    return NOPROC;

  PCB* child = parent->exited_list.next->pcb;
  assert(child->pstate == ZOMBIE);
  cpid = get_pid(child);
  cleanup_zombie(child, status);

  return cpid;
}


Pid_t sys_WaitChild(Pid_t cpid, int* status)
{
  /* Wait for specific child. */
  if(cpid != NOPROC) {
    return wait_for_specific_child(cpid, status);
  }
  /* Wait for any child */
  else {
    return wait_for_any_child(status);
  }

}


void sys_Exit(int exitval)
{ 

  //fprintf(stderr, "\n:)))))))\n");
  // OUR: we need to check if it works ok with processes and not threads
  PCB *curproc = CURPROC;  /* cache for efficiency */

  /* First, store the exit status */
  curproc->exitval = exitval;

   
    //Here, we must check that we are not the init task. 
    //If we are, we must wait until all child processes exit. 
   
  if(get_pid(curproc)==1) {

    while(sys_WaitChild(NOPROC,NULL)!=NOPROC);

  //call threadexit !!!!!
  //mexri kernel sleep metaferw sto thread exit

  } 
     
    

  sys_ThreadExit(exitval);

}





                      /***************/
                      /* SYSTEM INFO */
                      /***************/


/* procinfo control block only performs read and close operations*/
static file_ops procinfo_ops = {
  .Open = NULL,
  .Read = procinfo_read,
  .Write = NULL,
  .Close = procinfo_close
};


Fid_t sys_OpenInfo()
{
  //initializing fid and fcb 
	Fid_t fid = -1;
  FCB* fcb = NULL;

  /*check if exhausted fid*/
  if(FCB_reserve(1, &fid, &fcb) == 0){
    return NOFILE;
  }

  /*allocate space for a procinfo control block*/
  procinfo_cb* info_cb = (procinfo_cb*)xmalloc(sizeof(procinfo_cb));

  /*initialize its attribute*/
  info_cb->pcb_cursor = 0;

  /*initialize fcb's attributes*/
  fcb->streamobj = info_cb;
  fcb->streamfunc = &procinfo_ops;

  return fid;
}



int procinfo_read(void* _procinfocb, char* buf, unsigned int size){

  procinfo_cb* info_cb = (procinfo_cb*)_procinfocb; //casting

  /*if the procinfo control block is empty*/
  if(info_cb == NULL){
    return -1;
  }

  /*searching for the next used pcb using pcb cursor*/
  while(info_cb->pcb_cursor < MAX_PROC && PT[info_cb->pcb_cursor].pstate == FREE){
    info_cb->pcb_cursor++;
  }

  /*if we reached the end of file*/
  if(info_cb->pcb_cursor == MAX_PROC){
    return 0;
  }

  /*passing given info to the info of the procinfo control block*/
  procinfo* pinfo = info_cb->info;

  /*allocate space for the info of the procinfo*/
  pinfo = (procinfo*)xmalloc(sizeof(procinfo));

  /*get pid and ppid*/
  pinfo->pid = get_pid(&PT[info_cb->pcb_cursor]);
  pinfo->ppid = get_pid(PT[info_cb->pcb_cursor].parent);

  /*setting the flag for alive/dead processes*/
  if(PT[info_cb->pcb_cursor].pstate == ZOMBIE){
    pinfo->alive = 0; //if zombie -> not alive
  }
  else{
    pinfo->alive = 1; //alive
  }

  pinfo->thread_count = PT[info_cb->pcb_cursor].thread_count;
  pinfo->main_task = PT[info_cb->pcb_cursor].main_task;
  pinfo->argl = PT[info_cb->pcb_cursor].argl;

  /*checking and defining the length of the arguments*/
  int length = 0;  

  if(PT[info_cb->pcb_cursor].argl <= PROCINFO_MAX_ARGS_SIZE){
    length = PT[info_cb->pcb_cursor].argl; 
  }
  else{
    length = PROCINFO_MAX_ARGS_SIZE;  
  }

  /*copies third argument size characters from second argument to the first*/
  memcpy(pinfo->args, PT[info_cb->pcb_cursor].args, length);
  memcpy(buf, pinfo, size);

  /*free the info*/
  free(pinfo);

  /*move cursor to the next position*/
  info_cb->pcb_cursor++;

  /*returns the amount (size) of the read bytes*/
  return size;
}


int procinfo_close(void* _proccb){
 
  procinfo_cb* info_cb = (procinfo_cb*)_proccb;

  /*check if NULL*/
  if(info_cb == NULL){
    return -1;  //failure
  }

  /*if not free the procinfo control block and return 0*/
  free(info_cb);

  return 0; //success
}



