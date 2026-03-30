
#include "tinyos.h"
#include "kernel_sched.h"
#include "kernel_proc.h"
#include <assert.h>
#include "kernel_cc.h"
#include "kernel_streams.h"



/** 
  @brief Create a new thread in the current process.
  */
Tid_t sys_CreateThread(Task task, int argl, void* args)
{ // OUR: create ptcb, spawn thread, add new tcb through ptcb, ptcb added in list of curproc (pcb)
  // OUR: call start_main_thread (start_process_thread), return tid pointer to our ptcb (NOT TO PCB)

  PCB* curproc = CURPROC;
  PTCB* ptcb = acquire_PTCB();
  initialize_PTCB(ptcb);

  ptcb->argl = argl;
  ptcb->args = args;
  ptcb->task = task;

  rlist_push_back(&curproc->ptcb_list, &ptcb->ptcb_list_node);

  curproc->thread_count++;

  if(task!=NULL){

  TCB* tcb= spawn_thread(curproc, ptcb, start_process_thread);

  wakeup(tcb);

  return (Tid_t)ptcb;

  }

  return -1;

  
}

/**
  @brief Return the Tid of the current thread.
 */
Tid_t sys_ThreadSelf()
{
	return (Tid_t) cur_thread()->ptcb;
}

/**
  @brief Join the given thread.
  */
int sys_ThreadJoin(Tid_t tid, int* exitval)
{ // OUR: check for detached to see if we can ThreadJoin.if it is detached->exit from join(without exitval)
  // OUR: ref_count of tid + 1
  // OUR: returns 0 if join succeded and -1 if not

  Tid_t curTid = sys_ThreadSelf();
  PTCB* ptcb = (PTCB*)tid;

  if(rlist_find(& CURPROC->ptcb_list, ptcb, NULL) == NULL){
    return -1;
  }


  if(tid==NOTHREAD || tid == curTid){
    return -1;
  }

  
  ptcb->refcount++;

  while(ptcb->exited == 0 && ptcb->detached == 0 ){
      kernel_wait(&ptcb->exit_cv, SCHED_USER);
    }

  // OUR: use kernel_wait(.) 
  // OUR: im going to sleep, i have asked to wait for tid, go inside condVar of tid of the thread. wake me up when it all over
  // OUR: when i wake up if exited continue
  // OUR: ref_count of tid - 1 (exited)
  
  ptcb->refcount--;
  
  if(ptcb->detached==1){
    return -1;
  }
 
  if (exitval != NULL){
    *exitval = ptcb->exitval;
  }

  if (ptcb->refcount == 0 ){
    rlist_remove(&ptcb->ptcb_list_node);
    free(ptcb);
    //return -1;
  }

  
  return 0;

}


/**
  @brief Detach the given thread.
  */
int sys_ThreadDetach(Tid_t tid)
{

  //OUR: based on kernel_broadcast
  //wake up waiting threads 
  // OUR: returns 0 if detach succeded and -1 if not

  //Tid_t curTid = sys_ThreadSelf();
  PTCB* ptcb = (PTCB*)tid;

  if(rlist_find(& CURPROC->ptcb_list, ptcb, NULL) == NULL){
    return -1;
  }


  if(tid==NOTHREAD){
    return -1;
  }

  

  if(ptcb->exited == 1){
    return -1;
  }



  ptcb->detached = 1;

  kernel_broadcast(& ptcb->exit_cv);

  //initialize refcount
  //ptcb->refcount = 1;

  return 0;
}

/**
  @brief Terminate the current thread.
  */
void sys_ThreadExit(int exitval)
{

  // OUR: ?? TCB OR PCB ?? OEO

  PTCB* ptcb = (PTCB*)sys_ThreadSelf();
  PCB *curproc = CURPROC;
  curproc->thread_count--;
  

   // cache for efficiency 
  //fprintf(stderr, "\n:DDDDDDDD\n");

  if(curproc->thread_count == 0){

    if(get_pid(curproc) != 1) {
  
    PCB* initpcb = get_pcb(1);

    while(!is_rlist_empty(& curproc->children_list)) {
      rlnode* child = rlist_pop_front(& curproc->children_list);
      child->pcb->parent = initpcb;
      rlist_push_front(& initpcb->children_list, child);
    }

    //Add exited children to the initial task's exited list 
     //  and signal the initial task 
    if(!is_rlist_empty(& curproc->exited_list)) {
      rlist_append(& initpcb->exited_list, &curproc->exited_list);
      kernel_broadcast(& initpcb->child_exit);
    }

    //Put me into my parent's exited list
    rlist_push_front(& curproc->parent->exited_list, &curproc->exited_node);
    kernel_broadcast(& curproc->parent->child_exit);
  }

  assert(is_rlist_empty(& curproc->children_list));
  assert(is_rlist_empty(& curproc->exited_list));


  if(CURPROC->args){
    free(curproc->args);
    curproc->args = NULL;
  }

      // Clean up FIDT 
  for(int i=0;i<MAX_FILEID;i++) {
    if(curproc->FIDT[i] != NULL) {
    FCB_decref(curproc->FIDT[i]);
    curproc->FIDT[i] = NULL;
   }
  }
  
  // Disconnect my main_thread 
  curproc->main_thread = NULL;

  // Now, mark the process as exited.
  curproc->pstate = ZOMBIE;

}
  
  ptcb->exited = 1;
  ptcb->exitval = exitval;
  
  kernel_broadcast(&ptcb->exit_cv);

  //fprintf(stderr, "\n:D\n");
   // Bye-bye cruel world 
  kernel_sleep(EXITED, SCHED_USER); //vazei status exited epilegei epomeno pcb

  

  //OUR
  //OUR: decrease thread_count by 1
  //OUR: broadcat in list of threads that wait for it to finish
  
}