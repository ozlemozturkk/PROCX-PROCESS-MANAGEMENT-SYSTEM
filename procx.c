#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/msg.h>
#include <semaphore.h>
#include <pthread.h>
#include <signal.h>
#include <time.h>
#include <errno.h>
#include <sys/wait.h>

#define CMD_START     1   // Process başlatma komutu
#define CMD_TERMINATE 2   // Process sonlandırma komutu

#define FTOK_SHM_PATH "/tmp/procx_shm" // Shared memory için ftok fonksiyonunda kullanılacak dosya yolu
#define FTOK_MQ_PATH  "/tmp/procx_mq" // Message queue için ftok fonksiyonunda kullanılacak dosya yolu

#define SEM_NAME "/procx_sem"// Semaphore oluşturmak ve erişmek için kullanılacak isimlendirmeyi tanımladım

pthread_t monitor_tid; // Monitor thread'in thread ID bilgisini tutmak için değişken tanımladım

pthread_t ipc_tid;// IPC mesajlarını dinleyen thread'in thread ID bilgisini tutmak için değişken tanımladım


typedef enum {
    PROCESS_MODE_ATTACHED = 0,  // Shared memory'ye bağlı
    PROCESS_MODE_DETACHED = 1  // Shared memory'den ayrılmış
} ProcessMode;

typedef enum {
    PROCESS_STATUS_RUNNING = 0,  // Çalışıyor
    PROCESS_STATUS_TERMINATED = 1 // Sonlandırıldı
} ProcessStatus;


typedef struct {
    pid_t pid; //Process ID
    pid_t owner_pid; // Başlatan instance'ın PID'si
    char command[256]; //Çalıştırılan komut 
    ProcessMode mode; //Attached (0) veya Detached(1)
    ProcessStatus status; //Running(0) veya Terminated(1)
    time_t start_time; //Başlangıç zamanı
    int is_active; // Aktif mi? (1 : Evet , 0 : Hayır )
} ProcessInfo;

typedef struct {
    ProcessInfo processes[50]; // Maksimum 50 process 
    int process_count; //Aktif process sa
} SharedData;

typedef struct {
    long msg_type; // Mesaj tipi 
    int command; // Komut(START/TERMINATE)
    pid_t sender_pid; //Gönderen PID
    pid_t target_pid; // Hedef process PID
} Message;

SharedData *shared = NULL;   // Shared memory veri adresi
sem_t *sem = NULL;          // Semaphore adresi
int mqid = -1;              // Message queue ID
int shmid = -1;             // Shared memory ID
int keep_running = 1;       // Ana döngü kontrol 


// Yardımcı fonksiyonlar
void remove_process(int index);
void send_ipc_message(int command, pid_t target_pid);

// Ana işlev fonksiyonları
void start_process(void);
void list_processes(void);
void stop_process(void);

// IPC ve thread fonksiyonları
void init_ipc(void);
void *ipc_listener_thread(void *arg);
void *monitor_thread(void *arg);

// Menü ve yaşam döngüsü
void menu_loop(void);
void cleanup_and_exit(void);
void handle_sigint(int sig);

void remove_process(int index)
{
    // Silinen process'ten sonra gelen elemanları kaydırarak dizide boşluk oluşmasını engelledim
    for (int j = index; j < shared->process_count - 1; j++) {
        shared->processes[j] = shared->processes[j + 1];
    }
    // Listedeki process sayısını bir azaltarak güncelledim
    shared->process_count--;
}

void send_ipc_message(int command, pid_t target_pid)
{

     if (mqid < 0) return; // Message queue henüz oluşturulmadıysa fonksiyondan çıkıyorum

    Message msg;

    msg.msg_type   = 1;    // Mesaj tipini 1 olarak ayarladım (tüm instance'lar bu tipten mesaj alıyor)
    msg.command    = command;// Gönderilecek komutu (START / TERMINATE) mesaja ekledim
    msg.sender_pid = getpid();    // Mesajı gönderen instance'ın PID bilgisini ekledim
    msg.target_pid = target_pid;    // Mesajın hedefi olan process'in PID bilgisini ekledim

    if (msgsnd(mqid, &msg, sizeof(Message) - sizeof(long), 0) == -1)     // Mesajı message queue üzerinden diğer ProcX instance'larına gönderdim

    {
        perror("msgsnd");
    }
}


void start_process()
{
    char cmd[256];
    int mode;

    // Kullanıcıdan çalıştırılacak komutun alınmasını sağladım.
    printf("Çalıştırılacak komutu girin: ");
    scanf(" %[^\n]", cmd);

    // Process çalışma modunun seçilmesini sağladım.
    printf("Mod seçin (0: Attached, 1: Detached): ");
    scanf("%d", &mode);


    pid_t pid = fork();  // Yeni bir process oluşturmak için fork() çağırdım

    // fork hatası oluşturdum.
    if (pid < 0) {
        perror("fork");
        return;
    }

    // Child process oluşturdum.
    if (pid == 0)
    {

       
        if (mode == PROCESS_MODE_DETACHED) // Detached mod seçildiyse process'i terminalden ayırdım
        {
            setsid();
        }
        // execvp için komut string'ini argüman listesine ayırmasını sağladım.(sleep 100 -> {'sleep','100','NULL'})
        char *args[20];
        int i = 0;

        // Komut üzerinde değişiklik yapılacağı için kopyasını aldım.
        char *copy = strdup(cmd);

        // Komut boşluklara göre parçaladım.
        char *current_arg = strtok(copy, " ");
        while (current_arg != NULL && i < 19)
         {
            args[i++] = current_arg;
            current_arg = strtok(NULL, " ");
        }
        args[i] = NULL;        // Argüman dizisinin sonunu NULL ile işaretledim


        execvp(args[0], args);  // Komutu çalıştırmasını sağladım.
        perror("execvp");        // exec başarısız olursa hata mesajı verir.
        free(copy); // Ayrılan belleği serbest bıraktım
        exit(1);
    }

    else {

    //Parent process oluşturdum. 
    
    // Shared memory üzerinde race condition oluşmaması için semaphore kilidi aldım
    if (sem_wait(sem) == -1) {
        perror("sem_wait");
        return;
    }

    // Yeni process bilgisini shared memory'deki listeye ekledim
    int i = shared->process_count;
    if (i < 50) {
        shared->processes[i].pid = pid;
        shared->processes[i].owner_pid = getpid();
        strcpy(shared->processes[i].command, cmd);
        shared->processes[i].mode = mode;
        shared->processes[i].status = PROCESS_STATUS_RUNNING;
        shared->processes[i].start_time = time(NULL);
        shared->processes[i].is_active = 1;
        shared->process_count++;
    }
    // Shared memory üzerindeki kilidi serbest bıraktım
    if (sem_post(sem) == -1) {
        perror("sem_post");
    }

    send_ipc_message(CMD_START, pid); // Diğer ProcX instance'larını bilgilendirmek için IPC mesajı gönderdim


    printf("[SUCCESS] Process başlatıldı: PID %d\n", pid);
    }

}

void list_processes()
{
    // Shared memory üzerinde güvenli işlem yapabilmek için semaphore kilidini alıyorum
    if (sem_wait(sem) == -1)
    {
        perror("sem_wait");
        return;
    }

    printf("\n╔══════════════════════════════════════════════════════════════╗\n");
    printf("║                      ÇALIŞAN PROGRAMLAR                      ║\n");
    printf("╠══════════════════════════════════════════════════════════════╣\n");
    printf("║ %-6s | %-13s | %-10s | %-7s | %-12s  ║\n",
           "PID", "Command", "Mode", "Owner", "Süre");
    printf("╠══════════════════════════════════════════════════════════════╣\n");

    int aktif = 0;  // Aktif process sayısını tutmak için sayaç kullanıyorum

    // Shared memory'de kayıtlı tüm process'leri tek tek dolaşıyorum
    for (int i = 0; i < shared->process_count; i++)
    {
        // Aktif olmayan kayıtları atlıyorum
        if (!shared->processes[i].is_active)
            continue;

        pid_t pid = shared->processes[i].pid;

        // OS seviyesinde process hâlâ çalışıyor mu diye kontrol ediyorum
        if (kill(pid, 0) == -1 && errno == ESRCH)
        {
            // Process OS'te yoksa süresi dolmuş demektir
            // Bu yüzden shared memory'den kaydını siliyorum
            shared->processes[i].is_active = 0;
            shared->processes[i].status = PROCESS_STATUS_TERMINATED;

            remove_process(i);
            i--; // Dizi kaydığı için indeks ayarlaması yapıyorum

            continue;
        }

        // Process hâlâ çalışıyorsa listede göstermek için aktif sayısını artırıyorum
        aktif++;

        // Process'in ne kadar süredir çalıştığını hesaplıyorum
        int sure = (int)(time(NULL) - shared->processes[i].start_time);

        char sure_str[16];
        sprintf(sure_str, "%ds", sure);

        // Process bilgilerini tablo formatında ekrana yazdırıyorum
        printf("║ %-6d | %-13s | %-10s | %-7d | %-12s ║\n",
               shared->processes[i].pid,
               shared->processes[i].command,
               (shared->processes[i].mode == PROCESS_MODE_DETACHED ? "Detached" : "Attached"),
               shared->processes[i].owner_pid,
               sure_str);
    }

    printf("╚══════════════════════════════════════════════════════════════╝\n");
    printf("Toplam: %d process\n", aktif);

    // Shared memory üzerindeki işlemlerim bittiği için semaphore kilidini serbest bırakıyorum
    if (sem_post(sem) == -1)
        perror("sem_post");
}



void stop_process()
{
    int target;
    int found = 0;

     // Kullanıcıdan sonlandırmak istediğim process'in PID bilgisini alıyorum
    printf("Sonlandırılacak process PID: ");
    scanf("%d", &target);

    // Kendi çalışmakta olan ProcX programımı yanlışlıkla sonlandırmamayı garanti altına alıyorum
    if (target == getpid())
    {
        printf("[ERROR] Kendi programınızı sonlandıramazsınız.\n");
        return;
    }

    // Shared memory üzerinde race condition oluşmaması için semaforu kilitliyorum
    if (sem_wait(sem) == -1)
    {
        perror("sem_wait");
        return;
    }

    // Shared memory'deki aktif process listesini dolaşıyorum
    for (int i = 0; i < shared->process_count; i++)
    {
        if (shared->processes[i].pid == target &&
            shared->processes[i].is_active)
        {
            found = 1;

            // Process'i nazik bir şekilde sonlandırmak için SIGTERM sinyali gönderiyorum
            if (kill(target, SIGTERM) == -1)
            {

                // Sinyal gönderimi başarısız olursa shared memory'yi bozmadan çıkıyorum
                perror("kill");
                sem_post(sem);
                return;
            }
            else
            {
                printf("[INFO] Process %d'e SIGTERM gönderildi\n", target);
                sleep(1);
            }

            break;
        }
    }

    sem_post(sem);    // Shared memory üzerinde yaptığım işlemler bittiği için semaforu serbest bırakıyorum

    if (!found)     // Eğer girilen PID aktif process listesinde yoksa kullanıcıyı bilgilendiriyorum
    {
        printf("[ERROR] PID %d aktif process listesinde bulunamadı\n", target);
        return;
    }

    // Diğer ProcX instance'larının da bu process'in sonlandığını bilmesi için IPC bildirimi gönderiyorum
    send_ipc_message(CMD_TERMINATE, target);
}


void init_ipc()
{
    key_t shm_key, mq_key;     // Shared memory ve message queue için kullanılacak key değişkenlerini tanımladım

    // ftok fonksiyonunun çalışabilmesi için gerekli dosyaları oluşturdum
    int fd;
    fd = open(FTOK_SHM_PATH, O_CREAT | O_RDWR, 0666);
    if (fd != -1) close(fd);

    fd = open(FTOK_MQ_PATH, O_CREAT | O_RDWR, 0666);
    if (fd != -1) close(fd);

    // Shared memory için ftok kullanarak benzersiz bir key ürettim
    shm_key = ftok(FTOK_SHM_PATH, 'S');
    if (shm_key == -1) {
        perror("ftok shm");
        exit(1);
    }

    // Message queue için ftok kullanarak benzersiz bir key ürettim
    mq_key = ftok(FTOK_MQ_PATH, 'M');
    if (mq_key == -1) {
        perror("ftok mq");
        exit(1);
    }

    // Shared memory segmentini oluşturdum veya mevcutsa bağlandım
    shmid = shmget(shm_key, sizeof(SharedData), 0666 | IPC_CREAT);
    if (shmid == -1) {
        perror("shmget");
        exit(1);
    }

    // Shared memory segmentini process adres alanına bağladım
    shared = (SharedData *)shmat(shmid, NULL, 0);
    if (shared == (void *)-1) {
        perror("shmat");
        exit(1);
    }

    // İlk kullanım veya bozuk veri ihtimaline karşı shared memory içeriğini temizledim
    if (shared->process_count < 0 || shared->process_count > 50) {
        memset(shared, 0, sizeof(SharedData));
    }

    // Semaphore'u oluşturarak shared memory erişimini senkronize ettim
    sem_unlink(SEM_NAME);
    sem = sem_open(SEM_NAME, O_CREAT, 0666, 1);
    if (sem == SEM_FAILED) {
        perror("sem_open");
        exit(1);
    }

    // Instance'lar arası iletişim için message queue oluşturdum veya mevcutsa bağlandım
    mqid = msgget(mq_key, 0666 | IPC_CREAT);
    if (mqid == -1) {
        perror("msgget");
        exit(1);
    }
}


void *monitor_thread(void *arg)
{
    int status;  // waitpid çağrısından dönen durumu tutmak için kullandığım değişken

    while (keep_running)
    {
        sleep(2); // CPU kullanımını azaltmak için her döngüde 2 saniye bekliyorum

        // Shared memory’ye güvenli erişim sağlamak için semaphore kilidini alıyorum
        if (sem_wait(sem) == -1)
        {
            perror("sem_wait");
            continue;
        }

        // Shared memory’de kayıtlı tüm process’leri tek tek kontrol ediyorum
        for (int i = 0; i < shared->process_count; i++)
        {
            // Aktif olmayan process’leri atlıyorum
            if (!shared->processes[i].is_active)
                continue;

            // Sadece bu instance tarafından başlatılan process’leri izliyorum
            if (shared->processes[i].owner_pid != getpid())
                continue;

            // Kontrol edilecek process’in PID bilgisini alıyorum
            pid_t pid = shared->processes[i].pid;

            // Attached modda çalışan process’ler için waitpid ile sonlanma kontrolü yapıyorum
            if (shared->processes[i].mode == PROCESS_MODE_ATTACHED)
            {
                // Child process sonlanmış mı diye non-blocking waitpid çağırıyorum
                pid_t result = waitpid(pid, &status, WNOHANG);

                if (result > 0) // Process sonlanmışsa
                {
                    // Process’in artık aktif olmadığını işaretliyorum
                    shared->processes[i].is_active = 0;
                    shared->processes[i].status = PROCESS_STATUS_TERMINATED;

                    // Process’i shared memory listesinden kaldırıyorum
                    remove_process(i);
                    i--; // Dizi kaydırıldığı için indeks ayarlaması yapıyorum

                    // Diğer instance’lara process’in sonlandığını bildiriyorum
                    send_ipc_message(CMD_TERMINATE, pid);

                    // Kullanıcıya monitor tarafından tespit edilen sonlanma bilgisini yazdırıyorum
                    printf("\n[MONITOR] Process %d sonlandı\n", pid);
                    fflush(stdout);
                }
                else if (result == -1)
                {
                    // Process child değilse veya zaten toplanmışsa hata yazdırmıyorum
                    if (errno != ECHILD)
                        perror("waitpid");
                }
            }

            // Detached modda çalışan process’ler için sonlanma kontrolü yapıyorum
            else if (shared->processes[i].mode == PROCESS_MODE_DETACHED)
            {
                // Detached process için waitpid ile sonlanma durumunu kontrol ediyorum
                pid_t result = waitpid(pid, &status, WNOHANG);

                // Process sonlanmışsa veya artık child değilse (ECHILD)
                if (result > 0 || (result == -1 && errno == ECHILD))
                {
                    // Process’in durumunu sonlandırılmış olarak güncelliyorum
                    shared->processes[i].is_active = 0;
                    shared->processes[i].status = PROCESS_STATUS_TERMINATED;

                    // Process’i listeden kaldırıyorum
                    remove_process(i);
                    i--; // Dizi kayması nedeniyle indeks güncelliyorum

                    // Diğer instance’lara process’in sonlandığını bildiriyorum
                    send_ipc_message(CMD_TERMINATE, pid);

                    // Monitor tarafından algılanan sonlanma bilgisini ekrana yazdırıyorum
                    printf("\n[MONITOR] Process %d sonlandı\n", pid);
                    fflush(stdout);
                }
            }
        }

        // Shared memory üzerindeki işlemlerim bittiği için semaphore kilidini serbest bırakıyorum
        if (sem_post(sem) == -1)
            perror("sem_post");
    }

    // Thread sonlandırıldığında NULL döndürüyorum
    return NULL;
}

void *ipc_listener_thread(void *arg)
{
    Message msg; // Alınacak IPC mesajı oluşturdum

    while (keep_running) // Program çalıştığı sürece dinlenmesini sağladım
    {
        ssize_t receiveMessage = msgrcv(mqid,&msg,sizeof(Message) - sizeof(long),1,IPC_NOWAIT);  // Message queue'dan mesaj almaya çalışmasını sağladım


        if (receiveMessage > 0) // Mesaj alındıysa
        {
            if (msg.sender_pid == getpid()) // Kendi gönderdiğimiz mesajları atlamasını sağladım

                continue;

            if (msg.command == CMD_START)   // Gelen komuta göre bildirim yazdırmasını sağladım.

            {
                printf("[IPC] Yeni process başlatıldı: PID %d\n", msg.target_pid);
            }
            else if (msg.command == CMD_TERMINATE)
            {
                printf("[IPC] Process sonlandırıldı: PID %d\n", msg.target_pid);
            }

            fflush(stdout);  // Çıktıyı hemen ekrana basmasını sağladım.
        }
        else if (receiveMessage == -1 && errno != ENOMSG)
        {
            perror("msgrcv");
        }

        usleep(100000); // CPU kullanımını azaltmak için beklemesini sağladım.
    }

    return NULL;  // Thread sonlandırılmasını sağladım.
}



void menu_loop()
{
    while (1)
    {
        int secim;

        printf("\n╔════════════════════════════════════╗\n");
        printf("║             ProcX v1.0             ║\n");
        printf("╠════════════════════════════════════╣\n");
        printf("║ 1. Yeni Program Çalıştır           ║\n");
        printf("║ 2. Çalışan Programları Listele     ║\n");
        printf("║ 3. Program Sonlandır               ║\n");
        printf("║ 0. Çıkış                           ║\n");
        printf("╚════════════════════════════════════╝\n");

        // Kullanıcıdan seçim alınır
        printf("Seçiminiz: ");

         if (scanf("%d", &secim) != 1)
        {
            printf("[ERROR] Geçersiz giriş! Lütfen sayı giriniz.\n");
            while (getchar() != '\n');

            continue;
        }
        
        // Çıkış seçeneği
        if (secim == 0) { 
            keep_running = 0; // Tüm thread'lerin durması için kontrol bayrağı kapattım.
            break; 
        }

        // Yeni program çalıştırma seçeneği
        if (secim == 1) {
            start_process();// Yeni process başlatılır
            sleep(6);// Process'in kaydedilmesi ve IPC bildirimi için beklenir
            continue;
        }

         // Çalışan programları listeleme seçeneği
        if (secim == 2) {
            list_processes();// Shared memory'den aktif process'ler listelenir
            continue;
        }

        // Program sonlandırma seçeneği
        if (secim == 3) {
            stop_process();// Kullanıcının seçtiği process sonlandırılır
            sleep(3); // IPC bildiriminin işlenmesi için beklenir
            continue;
        }
         else
        {
            printf("[ERROR] Geçersiz seçim! Lütfen tekrar deneyin.\n");
        }
    }
}
   

void cleanup_and_exit(void)
{
    // Thread’leri düzgün kapatıyorum
    keep_running = 0;

    pthread_join(monitor_tid, NULL);    // Monitor thread'in tamamen sonlanmasını bekledim

    pthread_join(ipc_tid, NULL);     // IPC listener thread'in tamamen sonlanmasını bekledim

    sem_wait(sem);    // Shared memory üzerinde işlem yapmadan önce semaphore kilidi aldım

    // Bu instance tarafından başlatılmış attached process'leri sonlandırdım
    for (int i = 0; i < shared->process_count; i++)
    {
        if (shared->processes[i].is_active &&
            shared->processes[i].owner_pid == getpid() &&
            shared->processes[i].mode == PROCESS_MODE_ATTACHED)
        {
            kill(shared->processes[i].pid, SIGTERM);  // Process'e nazikçe sonlandırma sinyali gönderdim
           
            // Process'in artık aktif olmadığını işaretledim
            shared->processes[i].is_active = 0;
            shared->processes[i].status = PROCESS_STATUS_TERMINATED;
        }
    }

    sem_post(sem);

    shmdt(shared);   // Shared memory segmentinden ayrıldım

    sem_close(sem);  // Semaphore kullanımını sonlandırdım

    exit(0);
}


void handle_sigint(int sig)
{
    // Ctrl+C (SIGINT) alındığında programın güvenli şekilde kapanmasını sağladım

    keep_running = 0;
    cleanup_and_exit();    // Temizlik işlemlerini yapan fonksiyonu çağırdım

}

int main()
{
    signal(SIGINT, handle_sigint);    // Ctrl+C (SIGINT) sinyali alındığında programın güvenli şekilde kapanması için sinyal yakalayıcı tanımladım


    // IPC mekanizmaları (shared memory, semaphore, message queue) başlatılmasını sağladım.
    init_ipc();

    // Process durumlarını izleyen monitor thread başlattım
    pthread_create(&monitor_tid, NULL, monitor_thread, NULL);

    // Diğer instance'lardan gelen IPC mesajlarını dinleyen thread başlattım
    pthread_create(&ipc_tid, NULL, ipc_listener_thread, NULL);

    // Kullanıcı etkileşiminin olduğu ana menü döngüsü başlatılmasını sağladım.
    menu_loop();

    // Programdan çıkmadan önce gerekli temizlik işlemlerinin yapılmasını sağladım.
    cleanup_and_exit();

    // Programın normal şekilde sonlanmasını sağladım.
    return 0;
}